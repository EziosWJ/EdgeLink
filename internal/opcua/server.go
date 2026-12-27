package opcua

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	server "github.com/EziosWJ/EdgeLink/internal/opcua/stack"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/slave"
	"github.com/awcullen/opcua/ua"
)

const Namespace = "urn:edgelink:points"
const appURI = "urn:edgelink:server"

type Service struct {
	srv      *server.Server
	monitor  slave.Monitor
	Endpoint string
	done     chan struct{}
	once     sync.Once
}

func Start(c config.OPCUAServer, store *point.Store) (*Service, error) {
	host, _, err := net.SplitHostPort(c.ListenAddr)
	if err != nil || net.ParseIP(host) == nil {
		return nil, errors.New("opcua_server.listen_addr: literal IP required")
	}
	none := c.SecurityMode == "None"
	opts := []server.Option{server.WithSecurityPolicyNone(none), server.WithAnonymousIdentity(c.AllowAnonymous), server.WithServerDiagnostics(false), server.WithMaxSessionCount(64), server.WithMaxSubscriptionCount(256)}
	uri := appURI
	var dir string
	if none {
		if !net.ParseIP(host).IsLoopback() || !c.AllowAnonymous {
			return nil, errors.New("opcua_server.security_mode: anonymous loopback only")
		}
		dir, err = os.MkdirTemp("", "edgelink-test-ua-")
		if err != nil {
			return nil, err
		}
		defer os.RemoveAll(dir)
		if err = testPair(dir, host); err != nil {
			return nil, err
		}
	} else {
		if c.SecurityMode != "SignAndEncrypt" || !config.ValidCertificateRef(c.CertificateRef) {
			return nil, errors.New("opcua_server.certificate_ref: secure profile required")
		}
		root := os.Getenv("EDGELINK_OPCUA_PKI")
		if root == "" {
			root = "/etc/edgelink/opcua"
		}
		dir = filepath.Join(root, c.CertificateRef)
		trust := filepath.Join(dir, "trusted.pem")
		data, e := os.ReadFile(trust)
		if e != nil || !x509.NewCertPool().AppendCertsFromPEM(data) {
			return nil, errors.New("opcua_server.certificate_ref: missing or invalid trusted.pem")
		}
		pair, e := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"))
		key, ok := pair.PrivateKey.(*rsa.PrivateKey)
		if e != nil || !ok || key.N.BitLen() < 2048 {
			return nil, errors.New("opcua_server.certificate_ref: valid RSA certificate and key required")
		}
		leaf, e := x509.ParseCertificate(pair.Certificate[0])
		if e != nil || len(leaf.URIs) == 0 || time.Now().Before(leaf.NotBefore) || time.Now().After(leaf.NotAfter) {
			return nil, errors.New("opcua_server.certificate_ref: certificate requires valid dates and application URI")
		}
		uri = leaf.URIs[0].String()
		opts = append(opts, server.WithTrustedCertificatesPaths(trust, ""), server.WithAuthenticateX509IdentityFunc(func(id ua.X509Identity, _, _ string) error {
			certs, err := x509.ParseCertificates([]byte(id.Certificate))
			if err != nil {
				return ua.BadIdentityTokenInvalid
			}
			return ua.ValidateCertificate(certs, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, "", trust, "", "", "", "", false, false, false, false)
		}))
	}
	ln, err := net.Listen("tcp", c.ListenAddr)
	if err != nil {
		return nil, fmt.Errorf("opcua_server.listen_addr: %w", err)
	}
	endpoint := "opc.tcp://" + net.JoinHostPort(host, fmt.Sprint(ln.Addr().(*net.TCPAddr).Port)) + c.EndpointPath
	desc := ua.ApplicationDescription{ApplicationURI: uri, ProductURI: appURI, ApplicationName: ua.NewLocalizedText("EdgeLink", ""), ApplicationType: ua.ApplicationTypeServer, DiscoveryURLs: []string{endpoint}}
	srv, err := server.New(desc, filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"), endpoint, opts...)
	if err != nil {
		ln.Close()
		return nil, errors.New("opcua_server.certificate_ref: server initialization failed")
	}
	s := &Service{srv: srv, Endpoint: endpoint, done: make(chan struct{})}
	srv.Observe = s.monitor.Record
	err = s.addNodes(c.Nodes, store)
	if err != nil {
		ln.Close()
	}
	go func() {
		defer close(s.done)
		if e := srv.Serve(ln); e != ua.BadServerHalted {
			s.monitor.Record(false, "UA listener stopped", true)
		}
	}()
	if err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}
func (s *Service) Status() slave.Status {
	n := s.srv.SessionManager().Len()
	return s.monitor.Snapshot("opcua_server", &n)
}
func (s *Service) Close() { s.once.Do(func() { s.srv.Close(); <-s.done }) }

func (s *Service) addNodes(nodes []config.OPCUANode, store *point.Store) error {
	m := s.srv.NamespaceManager()
	ns := m.Add(Namespace)
	refs := func(parent, typ ua.NodeID) []ua.Reference {
		return []ua.Reference{
			ua.NewReference(ua.ReferenceTypeIDOrganizes, true, ua.NewExpandedNodeID(parent)),
			ua.NewReference(ua.ReferenceTypeIDHasTypeDefinition, false, ua.NewExpandedNodeID(typ)),
		}
	}
	folder := func(id, name string, parent ua.NodeID) error {
		return m.AddNodes(server.NewObjectNode(s.srv, ua.NewNodeIDString(ns, id), ua.NewQualifiedName(ns, name), ua.NewLocalizedText(name, ""), ua.LocalizedText{}, nil, refs(parent, ua.ObjectTypeIDFolderType), 0))
	}
	if err := folder("/", "EdgeLink", ua.ObjectIDObjectsFolder); err != nil {
		return err
	}
	devices := map[string]bool{}
	for i, n := range nodes {
		dev, pt, _ := strings.Cut(n.SourcePoint, ".")
		p, ok := store.Get(dev, pt)
		if !ok {
			return fmt.Errorf("opcua_server.nodes[%d].source_point: unavailable", i)
		}
		if !devices[dev] {
			if err := folder("/"+dev, dev, ua.NewNodeIDString(ns, "/")); err != nil {
				return err
			}
			devices[dev] = true
		}
		typ := ua.DataTypeIDDouble
		switch p.DataType {
		case "bool":
			typ = ua.DataTypeIDBoolean
		case "string":
			typ = ua.DataTypeIDString
		}
		name := n.DisplayName
		if name == "" {
			name = pt
		}
		v := server.NewVariableNode(s.srv, ua.NewNodeIDString(ns, n.ID), ua.NewQualifiedName(ns, n.ID), ua.NewLocalizedText(name, ""), ua.LocalizedText{}, nil, refs(ua.NewNodeIDString(ns, "/"+dev), ua.VariableTypeIDBaseDataVariableType), value(p), typ, ua.ValueRankScalar, nil, ua.AccessLevelsCurrentRead, 50, false, nil)
		v.SetReadValueHandler(func(*server.Session, ua.ReadValueID) ua.DataValue { p, _ := store.Get(dev, pt); return value(p) })
		if err := m.AddNodes(v); err != nil {
			return err
		}
	}
	return nil
}
func value(p point.PointValue) ua.DataValue {
	status := ua.StatusCode(0x80000000)
	switch p.Quality {
	case point.QualityGood:
		status = ua.Good
	case point.QualityInit:
		status = ua.BadWaitingForInitialData
	case point.QualityStale:
		status = ua.UncertainLastUsableValue
	}
	x := p.EngValue
	if x != nil && p.DataType != "bool" && p.DataType != "string" {
		v := reflect.ValueOf(x)
		t := reflect.TypeOf(float64(0))
		if v.CanConvert(t) {
			x = v.Convert(t).Float()
		} else {
			x = nil
			status = ua.StatusCode(0x80000000)
		}
	}
	return ua.NewDataValue(x, status, p.SampledAt, 0, time.Now().UTC(), 0)
}
func testPair(dir, host string) error {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	uri, _ := url.Parse(appURI)
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "EdgeLink"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(24 * time.Hour), URIs: []*url.URL{uri}, IPAddresses: []net.IP{net.ParseIP(host)}, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageDataEncipherment, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "server.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "server.key"), pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0600)
}
