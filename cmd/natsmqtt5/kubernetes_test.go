package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

// kubeAssets names the directory holding etcd, kube-apiserver and kubectl, as
// `setup-envtest use -p path` prints it. Without it these tests skip.
const kubeAssets = "NATSMQTT5_KUBE_ASSETS"

const clusterAdmin = "cluster-admin-token-0123456789"

// kubeAPI is a real API server with the shipped CRD and RBAC applied.
type kubeAPI struct {
	t                  *testing.T
	assets, server, ca string
	brokerToken        string
}

// spawn starts a binary of the assets and stops it with the test.
func spawn(t *testing.T, logs *syncBuffer, path string, args ...string) {
	t.Helper()
	cmd := exec.Command(path, args...) //nolint:gosec // G204: the test's own binaries
	cmd.Stdout, cmd.Stderr = logs, logs
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
}

func startKubernetes(t *testing.T) *kubeAPI {
	t.Helper()
	assets := os.Getenv(kubeAssets)
	if assets == "" {
		t.Skip("set " + kubeAssets + " to run against a real kube-apiserver")
	}
	dir := t.TempDir()
	etcd, peer, secure := freeAddr(t), freeAddr(t), freeAddr(t)
	_, port, err := net.SplitHostPort(secure)
	require.NoError(t, err)

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	signing := filepath.Join(dir, "sa.key")
	require.NoError(t, os.WriteFile(signing, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0o600))
	tokens := filepath.Join(dir, "tokens.csv")
	require.NoError(t, os.WriteFile(tokens, []byte(clusterAdmin+",admin,admin,system:masters\n"), 0o600))

	logs := &syncBuffer{}
	spawn(t, logs, filepath.Join(assets, "etcd"), "--data-dir", filepath.Join(dir, "etcd"),
		"--listen-client-urls", "http://"+etcd, "--advertise-client-urls", "http://"+etcd,
		"--listen-peer-urls", "http://"+peer, "--unsafe-no-fsync")
	certs := filepath.Join(dir, "certs")
	spawn(t, logs, filepath.Join(assets, "kube-apiserver"), "--etcd-servers", "http://"+etcd,
		"--cert-dir", certs, "--bind-address", "127.0.0.1", "--secure-port", port,
		"--token-auth-file", tokens, "--authorization-mode", "RBAC",
		"--service-account-issuer", "https://natsmqtt5.test", "--service-account-key-file", signing,
		"--service-account-signing-key-file", signing, "--service-cluster-ip-range", "10.0.0.0/24")

	k := &kubeAPI{t: t, assets: assets, server: "https://" + secure, ca: filepath.Join(certs, "apiserver.crt")}
	require.Eventually(t, func() bool {
		_, err := k.tryKubectl("", "get", "serviceaccounts", "-n", "default")
		return err == nil
	}, 60*time.Second, 200*time.Millisecond, "the API server should answer:\n%s", logs.String())

	k.kubectl("", "apply", "-f", "../../deploy/kubernetes/crd.yaml")
	// Not `kubectl wait`: it fails outright on a CRD that has no status yet.
	require.Eventually(t, func() bool {
		_, err := k.tryKubectl("", "get", "mqttclients", "-n", "default")
		return err == nil
	}, 30*time.Second, 200*time.Millisecond, "the resource should be served")
	k.kubectl("", "apply", "-n", "default", "-f", "../../deploy/kubernetes/rbac.yaml", "-f", "../../deploy/kubernetes/rbac-secrets.yaml")
	k.brokerToken = filepath.Join(dir, "broker-token")
	token := k.kubectl("", "create", "token", "natsmqtt5", "-n", "default", "--duration=1h")
	require.NoError(t, os.WriteFile(k.brokerToken, []byte(token), 0o600))
	return k
}

func (k *kubeAPI) tryKubectl(stdin string, args ...string) (string, error) {
	cmd := exec.Command(filepath.Join(k.assets, "kubectl"), append([]string{ //nolint:gosec // G204
		"--server", k.server, "--certificate-authority", k.ca, "--token", clusterAdmin}, args...)...)
	cmd.Stdin = strings.NewReader(stdin)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		return errOut.String(), err
	}
	return out.String(), nil
}

func (k *kubeAPI) kubectl(stdin string, args ...string) string {
	k.t.Helper()
	out, err := k.tryKubectl(stdin, args...)
	require.NoError(k.t, err, "kubectl %v: %s", args, out)
	return strings.TrimSpace(out)
}

// define applies an MQTTClient with the given spec, written as JSON.
func (k *kubeAPI) define(name, spec string) {
	k.t.Helper()
	k.kubectl(`{"apiVersion":"natsmqtt5.taumatix.dev/v1alpha1","kind":"MQTTClient","metadata":{"name":"`+name+
		`","namespace":"default"},"spec":`+spec+`}`, "apply", "-f", "-")
}

func (k *kubeAPI) secret(name, password string) {
	k.t.Helper()
	k.kubectl(`{"apiVersion":"v1","kind":"Secret","metadata":{"name":"`+name+
		`","namespace":"default","labels":{"natsmqtt5.taumatix.dev/client-credential":"true"}},"stringData":{"password":"`+
		password+`"}}`, "apply", "-f", "-")
}

// ready waits for the Ready condition to read status and reason.
func (k *kubeAPI) ready(name, want string) {
	k.t.Helper()
	var got string
	require.Eventually(k.t, func() bool {
		got = k.kubectl("", "get", "mqttclient", name, "-n", "default", "-o",
			`jsonpath={.status.conditions[0].status}/{.status.conditions[0].reason}`)
		return got == want
	}, 10*time.Second, 100*time.Millisecond, "%s should be %s, it is %s", name, want, got)
}

func (k *kubeAPI) flags() []string {
	return []string{"-clients-kubernetes", "-kube-namespace", "default", "-kube-api-server", k.server,
		"-kube-token-file", k.brokerToken, "-kube-ca-file", k.ca}
}

func hashOf(t *testing.T, password string) string {
	t.Helper()
	h, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	require.NoError(t, err)
	return string(h)
}

// eventually connects, retrying until the definitions have caught up.
func (m *managed) eventually(user, password string) *mqttClient {
	m.t.Helper()
	var c *mqttClient
	require.Eventually(m.t, func() bool {
		var err error
		c, err = m.connect(resume(user, user, password))
		return err == nil
	}, 10*time.Second, 100*time.Millisecond, "%s should connect; log:\n%s", user, m.logs.String())
	return c
}

// MQTTClient resources and their Secrets are applied as they change, with the
// permissions deploy/kubernetes grants and no more.
func TestTheCommandFollowsMQTTClientResources(t *testing.T) {
	k := startKubernetes(t)
	// Already there when the broker starts, so it must be loaded before it listens.
	k.define("sensor", `{"password":{"hash":"`+hashOf(t, "pw")+`"},"publish":["site/%u/#"],"subscribe":["site/%u/#"]}`)
	m := startManaged(t, startNATS(t), k.flags()...)

	t.Run("a resource that predates the broker", func(t *testing.T) {
		c := m.accepted(signIn("sensor", "sensor", "pw"))
		assert.Equal(t, byte(1), c.subscribe(t, "site/sensor/a"))
		assert.Equal(t, codeNotAuthorized, c.publish(t, "site/other", "1"))
		k.ready("sensor", "True/InForce")
	})

	t.Run("a Secret is followed when it rotates", func(t *testing.T) {
		k.secret("meter-password", "first")
		k.define("meter", `{"password":{"secretRef":{"name":"meter-password","key":"password"}},"publish":["m/#"]}`)
		c := m.eventually("meter", "first")
		k.secret("meter-password", "second")
		c.disconnected(t)
		again := m.eventually("meter", "second")
		assert.True(t, again.ack.SessionPresent, "a rotated password keeps the session")
		m.refused(signIn("meter", "meter", "first"), codeBadLogin)

		k.kubectl("", "delete", "secret", "meter-password", "-n", "default")
		again.disconnected(t)
		k.ready("meter", "False/BadPassword")
		m.refused(signIn("meter", "meter", "second"), codeBadLogin)
		k.secret("meter-password", "third")
		assert.True(t, m.eventually("meter", "third").ack.SessionPresent, "and so does a Secret that was missing for a while")
	})

	t.Run("a hash in a Secret", func(t *testing.T) {
		k.secret("hashed", hashOf(t, "from-hash"))
		k.define("pump", `{"password":{"hashSecretRef":{"name":"hashed","key":"password"}}}`)
		m.eventually("pump", "from-hash")
	})

	t.Run("permissions change under a live connection", func(t *testing.T) {
		c := m.accepted(signIn("sensor-live", "sensor", "pw"))
		c.subscribe(t, "site/sensor/a")
		k.define("sensor", `{"password":{"hash":"`+hashOfExisting(t, k, "sensor")+`"},"publish":["site/%u/#"]}`)
		waitLog(t, m.logs, "removing a subscription whose permission was revoked", 1)
		assert.Equal(t, codeNotAuthorized, c.subscribe(t, "site/sensor/a"))
	})

	t.Run("two resources for one identity, and two anonymous ones", func(t *testing.T) {
		k.define("sensor-again", `{"username":"sensor","password":{"hash":"`+hashOf(t, "other")+`"}}`)
		k.ready("sensor-again", "False/Duplicate")
		k.define("guest", `{"anonymous":true,"clientIds":{"any":true},"subscribe":["public/#"]}`)
		k.ready("guest", "True/InForce")
		k.define("visitor", `{"anonymous":true,"clientIds":{"prefixes":["v-"]}}`)
		k.ready("visitor", "False/Rejected")
		m.accepted(signIn("someone", "", ""))
	})

	t.Run("the API server refuses a resource with two password sources", func(t *testing.T) {
		out, err := k.tryKubectl(`{"apiVersion":"natsmqtt5.taumatix.dev/v1alpha1","kind":"MQTTClient","metadata":{"name":"bad","namespace":"default"},`+
			`"spec":{"password":{"hash":"x","secretRef":{"name":"a","key":"b"}}}}`, "apply", "-f", "-")
		require.Error(t, err)
		assert.Contains(t, out, "exactly one of")
	})

	t.Run("deleting a resource ends the client and its session", func(t *testing.T) {
		c := m.eventually("pump", "from-hash")
		k.kubectl("", "delete", "mqttclient", "pump", "-n", "default")
		c.disconnected(t)
		m.refused(signIn("pump", "pump", "from-hash"), codeBadLogin)
		k.define("pump", `{"password":{"hashSecretRef":{"name":"hashed","key":"password"}}}`)
		assert.False(t, m.eventually("pump", "from-hash").ack.SessionPresent)
	})

	t.Run("the admin API shows resources and will not write them", func(t *testing.T) {
		status, body := m.call(http.MethodGet, "/v1/clients/sensor", "")
		require.Equal(t, http.StatusOK, status, body)
		var got struct{ Source string }
		require.NoError(t, json.Unmarshal([]byte(body), &got))
		assert.Equal(t, "kubernetes", got.Source)
		status, body = m.call(http.MethodPut, "/v1/clients/sensor", passwordClient("x", "#"))
		assert.Equal(t, http.StatusConflict, status, body)
		status, body = m.call(http.MethodDelete, "/v1/clients/sensor", "")
		assert.Equal(t, http.StatusConflict, status, body)
		m.define("from-api", passwordClient("pw", "#"))
		m.accepted(signIn("from-api", "from-api", "pw"))
	})
}

// A broker not allowed to read Secrets turns away the clients that name one,
// and goes on applying everything else.
func TestUnreadableSecretsDoNotHoldUpOtherChanges(t *testing.T) {
	k := startKubernetes(t)
	k.kubectl("", "delete", "rolebinding", "natsmqtt5-secrets", "-n", "default")
	k.define("sensor", `{"password":{"hash":"`+hashOf(t, "pw")+`"}}`)
	m := startManaged(t, startNATS(t), k.flags()...)
	c := m.accepted(signIn("sensor", "sensor", "pw"))

	k.define("meter", `{"password":{"secretRef":{"name":"meter-password","key":"password"}}}`)
	k.ready("meter", "False/BadPassword")
	k.kubectl("", "delete", "mqttclient", "sensor", "-n", "default")

	c.disconnected(t)
	m.refused(signIn("sensor", "sensor", "pw"), codeBadLogin)
}

// A resource deleted and created again while no broker was running is another
// client, and an invalid certificate resource does not fall back to "undefined".
func TestARecreatedOrInvalidResourceInheritsNothing(t *testing.T) {
	k := startKubernetes(t)
	dir := t.TempDir()
	certPath, keyPath, pool := selfSigned(t, dir)
	ca := newTestCA(t, dir, "devices")
	device := ca.clientCert(t, "device-1")
	spec := `{"password":{"hash":"` + hashOf(t, "pw") + `"}}`
	k.define("sensor", spec)
	k.define("device-1", `{"certificate":{},"publish":["a/#/b"]}`)
	ns := startNATS(t)
	args := append(k.flags(), "-tls-cert", certPath, "-tls-key", keyPath, "-tls-client-ca", ca.path, "-auth-allow-undefined-certificates")
	first := startManaged(t, ns, args...)
	connect := func(m *managed) *mqttClient {
		c, err := dialTLS(t, m.mqtt, pool, &tls.Certificate{}, resume("sensor", "sensor", "pw"))
		require.NoError(t, err, m.logs.String())
		return c
	}
	c := connect(first)
	c.subscribe(t, "site/cmd")
	_, err := dialTLS(t, first.mqtt, pool, &device, signIn("device-1", "", ""))
	require.Error(t, err, "an invalid definition turns its certificate away")
	require.NoError(t, c.Disconnect(&paho.Disconnect{}))
	first.stop()

	k.kubectl("", "delete", "mqttclient", "sensor", "-n", "default")
	k.define("sensor", spec)
	second := startManaged(t, ns, args...)

	assert.False(t, connect(second).ack.SessionPresent)
}

// hashOfExisting reads back the inline hash of a resource, so an edit can keep it.
func hashOfExisting(t *testing.T, k *kubeAPI, name string) string {
	t.Helper()
	return k.kubectl("", "get", "mqttclient", name, "-n", "default", "-o", "jsonpath={.spec.password.hash}")
}

// Without -admin-listen the resources are the only source, and no JetStream
// bucket is needed for them.
func TestTheCommandTakesClientsFromKubernetesAlone(t *testing.T) {
	k := startKubernetes(t)
	k.define("sensor", `{"password":{"hash":"`+hashOf(t, "pw")+`"}}`)
	ns := startNATS(t)
	addr, logs := freeAddr(t), &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	args := append([]string{"-nats", ns.ClientURL(), "-listen", addr}, k.flags()...)
	go func() { done <- runContext(ctx, args, env(nil), io.Discard, logs) }()
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-done)
	})
	m := &managed{t: t, mqtt: addr, logs: logs}

	require.Eventually(t, func() bool {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			return false
		}
		_ = c.Close()
		return true
	}, 15*time.Second, 50*time.Millisecond, logs.String())
	m.accepted(signIn("sensor", "sensor", "pw"))
	m.refused(signIn("anyone", "", ""), codeNotAuthorized)
}
