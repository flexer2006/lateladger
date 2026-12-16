package grpcservice

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"errors"
	"net/url"
	"strings"
	"time"
	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/flexer2006/lateledger/internal/domain"
)

const (
	metadataAuthorizationKey = "authorization"
	metadataAPIKey           = "x-api-key"
	bearerPrefix             = "Bearer "
	jwtAlgHS256              = "HS256"
	spiffeScheme             = "spiffe"
	spiffeTenantPathPrefix   = "/tenant/"

	healthCheckMethod = "/grpc.health.v1.Health/Check"
	healthWatchMethod = "/grpc.health.v1.Health/Watch"
	healthListMethod  = "/grpc.health.v1.Health/List"

	errMsgUnauthenticated    = "missing or invalid authentication credentials"
	errMsgUnauthorizedTenant = "authenticated tenant does not match request tenant_id"
)

var (
	errMissingCredentials   = errors.New("missing authentication credentials")
	errInvalidCredentials   = errors.New("invalid authentication credentials")
	errExpiredToken         = errors.New("authentication token expired")
	errUnsupportedAlgorithm = errors.New("unsupported jwt signing algorithm")
	errMissingPeerTLS       = errors.New("missing verified client TLS certificate")
)

type authTenantContextKey struct{}

type Authenticator interface {
	Authenticate(ctx context.Context) (uuid.UUID, error)
}

type tenantScopedRequest interface {
	GetTenantId() string
}

func WithAuthenticatedTenant(ctx context.Context, tenantID uuid.UUID) context.Context {
	return context.WithValue(ctx, authTenantContextKey{}, tenantID)
}

func AuthenticatedTenantFromContext(ctx context.Context) (uuid.UUID, bool) {
	if ctx == nil {
		return uuid.Nil(), false
	}
	tenantID, ok := ctx.Value(authTenantContextKey{}).(uuid.UUID)
	if !ok || tenantID == uuid.Nil() {
		return uuid.Nil(), false
	}
	return tenantID, true
}

func isHealthMethod(fullMethod string) bool {
	return fullMethod == healthCheckMethod || fullMethod == healthWatchMethod || fullMethod == healthListMethod
}

func mapAuthError(err error) error {
	if st, ok := status.FromError(err); ok {
		return st.Err()
	}
	return status.Error(codes.Unauthenticated, errMsgUnauthenticated)
}

func validateRequestTenant(authedTenant uuid.UUID, msg any) error {
	tr, ok := msg.(tenantScopedRequest)
	if !ok {
		return nil
	}
	if reqTenant, err := uuid.Parse(tr.GetTenantId()); err == nil && reqTenant != uuid.Nil() && reqTenant != authedTenant {
		return ToGRPCStatus(domain.NewError(domain.CodeUnauthorizedTenant, errMsgUnauthorizedTenant))
	}
	return nil
}

func UnaryServerInterceptor(auth Authenticator) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if auth == nil || (info != nil && isHealthMethod(info.FullMethod)) {
			return handler(ctx, req)
		}
		authedTenant, err := auth.Authenticate(ctx)
		if err != nil || authedTenant == uuid.Nil() {
			return nil, mapAuthError(err)
		}
		if tErr := validateRequestTenant(authedTenant, req); tErr != nil {
			return nil, tErr
		}
		return handler(WithAuthenticatedTenant(ctx, authedTenant), req)
	}
}

type authedServerStream struct {
	grpc.ServerStream
	authedTenant uuid.UUID
}

func (s *authedServerStream) Context() context.Context {
	return WithAuthenticatedTenant(s.ServerStream.Context(), s.authedTenant)
}

func (s *authedServerStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	return validateRequestTenant(s.authedTenant, m)
}

func StreamServerInterceptor(auth Authenticator) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if auth == nil || (info != nil && isHealthMethod(info.FullMethod)) {
			return handler(srv, ss)
		}
		authedTenant, err := auth.Authenticate(ss.Context())
		if err != nil || authedTenant == uuid.Nil() {
			return mapAuthError(err)
		}
		wrapped := new(authedServerStream{
			ServerStream: ss,
			authedTenant: authedTenant,
		})
		return handler(srv, wrapped)
	}
}

func extractBearerOrAPIKey(ctx context.Context) (string, bool) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", false
	}
	for _, val := range md.Get(metadataAuthorizationKey) {
		if len(val) > len(bearerPrefix) && strings.EqualFold(val[:len(bearerPrefix)], bearerPrefix) {
			tok := strings.TrimSpace(val[len(bearerPrefix):])
			if tok != "" {
				return tok, true
			}
		}
	}
	for _, val := range md.Get(metadataAPIKey) {
		tok := strings.TrimSpace(val)
		if tok != "" {
			return tok, true
		}
	}
	return "", false
}

type staticTokenEntry struct {
	token    string
	tenantID uuid.UUID
}

type StaticTokenAuthenticator struct {
	entries []staticTokenEntry
}

func NewStaticTokenAuthenticator(tokens map[string]uuid.UUID) *StaticTokenAuthenticator {
	entries := make([]staticTokenEntry, 0, len(tokens))
	for tok, tenantID := range tokens {
		if tok != "" && tenantID != uuid.Nil() {
			entries = append(entries, staticTokenEntry{token: tok, tenantID: tenantID})
		}
	}
	return new(StaticTokenAuthenticator{entries: entries})
}

func (a *StaticTokenAuthenticator) Authenticate(ctx context.Context) (uuid.UUID, error) {
	if a == nil {
		return uuid.Nil(), errInvalidCredentials
	}
	tok, ok := extractBearerOrAPIKey(ctx)
	if !ok {
		return uuid.Nil(), errMissingCredentials
	}
	matched := uuid.Nil()
	found := 0
	subtle.WithDataIndependentTiming(func() {
		for _, entry := range a.entries {
			if subtle.ConstantTimeCompare([]byte(tok), []byte(entry.token)) == 1 {
				matched = entry.tenantID
				found = 1
			}
		}
	})
	if found != 1 {
		return uuid.Nil(), errInvalidCredentials
	}
	return matched, nil
}

type jwtHeader struct {
	Alg string `json:"alg"`
}

type jwtClaims struct {
	TenantID string `json:"tenant_id"`
	Exp      int64  `json:"exp"`
}

type HMACTokenAuthenticator struct {
	nowFn  func() time.Time
	secret []byte
}

func NewHMACTokenAuthenticator(secret []byte) *HMACTokenAuthenticator {
	cloned := make([]byte, len(secret))
	copy(cloned, secret)
	return new(HMACTokenAuthenticator{
		secret: cloned,
		nowFn:  time.Now,
	})
}

func (a *HMACTokenAuthenticator) Authenticate(ctx context.Context) (uuid.UUID, error) {
	if a == nil || len(a.secret) == 0 {
		return uuid.Nil(), errInvalidCredentials
	}
	tok, ok := extractBearerOrAPIKey(ctx)
	if !ok {
		return uuid.Nil(), errMissingCredentials
	}
	hdrPart, rest, ok := strings.Cut(tok, ".")
	if !ok {
		return uuid.Nil(), errInvalidCredentials
	}
	claimsPart, sigPart, ok := strings.Cut(rest, ".")
	if !ok || strings.Contains(sigPart, ".") {
		return uuid.Nil(), errInvalidCredentials
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(hdrPart)
	if err != nil {
		return uuid.Nil(), errInvalidCredentials
	}
	var hdr jwtHeader
	if uErr := jsonv2.Unmarshal(headerBytes, &hdr); uErr != nil {
		return uuid.Nil(), errInvalidCredentials
	}
	if hdr.Alg != jwtAlgHS256 {
		return uuid.Nil(), errUnsupportedAlgorithm
	}

	gotSig, err := base64.RawURLEncoding.DecodeString(sigPart)
	if err != nil {
		return uuid.Nil(), errInvalidCredentials
	}

	signingInput := hdrPart + "." + claimsPart
	var sigMatch int
	subtle.WithDataIndependentTiming(func() {
		mac := hmac.New(sha256.New, a.secret)
		mac.Write([]byte(signingInput))
		expectedSig := mac.Sum(nil)
		sigMatch = subtle.ConstantTimeCompare(gotSig, expectedSig)
	})
	if sigMatch != 1 {
		return uuid.Nil(), errInvalidCredentials
	}

	claimsBytes, err := base64.RawURLEncoding.DecodeString(claimsPart)
	if err != nil {
		return uuid.Nil(), errInvalidCredentials
	}
	var claims jwtClaims
	if uErr := jsonv2.Unmarshal(claimsBytes, &claims); uErr != nil {
		return uuid.Nil(), errInvalidCredentials
	}
	if claims.Exp > 0 && a.nowFn().UTC().Unix() > claims.Exp {
		return uuid.Nil(), errExpiredToken
	}
	tenantID, err := uuid.Parse(claims.TenantID)
	if err != nil || tenantID == uuid.Nil() {
		return uuid.Nil(), errInvalidCredentials
	}
	return tenantID, nil
}

type MTLSAuthenticator struct{}

func NewMTLSAuthenticator() *MTLSAuthenticator {
	return new(MTLSAuthenticator{})
}

func (a *MTLSAuthenticator) Authenticate(ctx context.Context) (uuid.UUID, error) {
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.AuthInfo == nil {
		return uuid.Nil(), errMissingPeerTLS
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
		return uuid.Nil(), errMissingPeerTLS
	}
	cert := tlsInfo.State.VerifiedChains[0][0]
	tenantID, ok := tenantIDFromCertificate(cert)
	if !ok {
		return uuid.Nil(), errInvalidCredentials
	}
	return tenantID, nil
}

func tenantIDFromCertificate(cert *x509.Certificate) (uuid.UUID, bool) {
	if cert == nil {
		return uuid.Nil(), false
	}
	for _, uri := range cert.URIs {
		if id, ok := parseSPIFFETenantURI(uri); ok {
			return id, true
		}
	}
	if id, err := uuid.Parse(strings.TrimSpace(cert.Subject.CommonName)); err == nil && id != uuid.Nil() {
		return id, true
	}
	for _, ou := range cert.Subject.OrganizationalUnit {
		if id, err := uuid.Parse(strings.TrimSpace(ou)); err == nil && id != uuid.Nil() {
			return id, true
		}
	}
	return uuid.Nil(), false
}

func parseSPIFFETenantURI(uri *url.URL) (uuid.UUID, bool) {
	if uri == nil || uri.Scheme != spiffeScheme {
		return uuid.Nil(), false
	}
	if !strings.HasPrefix(uri.Path, spiffeTenantPathPrefix) {
		return uuid.Nil(), false
	}
	raw := strings.TrimPrefix(uri.Path, spiffeTenantPathPrefix)
	if idx := strings.IndexByte(raw, '/'); idx >= 0 {
		raw = raw[:idx]
	}
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil() {
		return uuid.Nil(), false
	}
	return id, true
}

type MultiAuthenticator struct {
	auths []Authenticator
}

func NewMultiAuthenticator(auths ...Authenticator) *MultiAuthenticator {
	filtered := make([]Authenticator, 0, len(auths))
	for _, a := range auths {
		if a != nil {
			filtered = append(filtered, a)
		}
	}
	return new(MultiAuthenticator{auths: filtered})
}

func (a *MultiAuthenticator) Authenticate(ctx context.Context) (uuid.UUID, error) {
	if a == nil || len(a.auths) == 0 {
		return uuid.Nil(), errMissingCredentials
	}
	for _, auth := range a.auths {
		tenantID, err := auth.Authenticate(ctx)
		if err == nil && tenantID != uuid.Nil() {
			return tenantID, nil
		}
	}
	return uuid.Nil(), errInvalidCredentials
}
