// Package kubeclients reads client definitions from MQTTClient custom resources,
// with the Secrets they name, and writes back whether each is in force.
package kubeclients

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/taumatix/natsmqtt5/internal/domains/auth/clients"
	"github.com/taumatix/natsmqtt5/internal/domains/kube"
)

const (
	// Group and Version are the MQTTClient resource's.
	Group   = "natsmqtt5.taumatix.dev"
	Version = "v1alpha1"
	// SecretLabel marks the Secrets the broker reads. Others are never listed.
	SecretLabel = Group + "/client-credential"
)

// Source turns the resources of one namespace into client definitions.
type Source struct {
	Client    *kube.Client
	Namespace string
	Logger    *slog.Logger
	// Apply installs the whole set and returns, by identity, why a definition
	// is not in force.
	Apply func([]clients.Client) map[string]string

	mu        sync.Mutex
	resources map[string]resource
	secrets   map[string]map[string][]byte
	// secretsWanted is set once a resource names a Secret, which is when the
	// broker starts to need permission to read them.
	secretsWanted  bool
	secretsSynced  bool
	resourcesReady bool
	// started is set once a first set has been applied.
	started    bool
	synced     chan struct{}
	syncedOnce sync.Once
	ctx        context.Context
}

type secretKey struct {
	Name string `json:"name"`
	Key  string `json:"key"`
}

type spec struct {
	// Username is the identity; the resource's name when empty.
	Username string `json:"username"`
	Disabled bool   `json:"disabled"`
	Password *struct {
		Hash          string     `json:"hash"`
		HashSecretRef *secretKey `json:"hashSecretRef"`
		SecretRef     *secretKey `json:"secretRef"`
	} `json:"password"`
	Certificate *clients.Certificate `json:"certificate"`
	Anonymous   bool                 `json:"anonymous"`
	ClientIDs   clients.ClientIDs    `json:"clientIds"`
	Publish     []string             `json:"publish"`
	Subscribe   []string             `json:"subscribe"`
}

type condition struct {
	Type               string `json:"type"`
	Status             string `json:"status"`
	Reason             string `json:"reason"`
	Message            string `json:"message"`
	ObservedGeneration int64  `json:"observedGeneration"`
	LastTransitionTime string `json:"lastTransitionTime"`
}

type resource struct {
	Metadata struct {
		Name              string `json:"name"`
		UID               string `json:"uid"`
		Generation        int64  `json:"generation"`
		CreationTimestamp string `json:"creationTimestamp"`
	} `json:"metadata"`
	Spec   json.RawMessage `json:"spec"`
	Status struct {
		Conditions []condition `json:"conditions"`
	} `json:"status"`
}

// Run watches until ctx ends and returns once the first set has been applied.
func (s *Source) Run(ctx context.Context) error {
	s.ctx, s.synced = ctx, make(chan struct{})
	informer := &kube.Informer{
		Client: s.Client, Logger: s.Logger,
		Path: "/apis/" + Group + "/" + Version + "/namespaces/" + s.Namespace + "/mqttclients",
	}
	go informer.Run(ctx, s.resourcesChanged)
	select {
	case <-s.synced:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(30 * time.Second):
		return fmt.Errorf("no answer listing the MQTTClient resources (and the Secrets they name) in %q within 30s; "+
			"check the CRD is installed and the service account may read them", s.Namespace)
	}
}

func (s *Source) resourcesChanged(objects kube.Objects) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resources = map[string]resource{}
	for name, raw := range objects {
		var r resource
		if err := json.Unmarshal(raw, &r); err != nil {
			s.Logger.Error("ignoring an unreadable MQTTClient", "name", name, "error", err)
			continue
		}
		s.resources[name] = r
		var sp spec
		if json.Unmarshal(r.Spec, &sp) == nil && sp.Password != nil &&
			(sp.Password.SecretRef != nil || sp.Password.HashSecretRef != nil) && !s.secretsWanted {
			s.secretsWanted = true
			go (&kube.Informer{
				Client: s.Client, Logger: s.Logger, LabelSelector: SecretLabel + "=true",
				Path: "/api/v1/namespaces/" + s.Namespace + "/secrets",
			}).Run(s.ctx, s.secretsChanged)
		}
	}
	s.resourcesReady = true
	s.publishLocked()
}

func (s *Source) secretsChanged(objects kube.Objects) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.secrets = map[string]map[string][]byte{}
	for name, raw := range objects {
		var secret struct {
			Data map[string]string `json:"data"`
		}
		if err := json.Unmarshal(raw, &secret); err != nil {
			s.Logger.Error("ignoring an unreadable Secret", "name", name, "error", err)
			continue
		}
		data := map[string][]byte{}
		for k, v := range secret.Data {
			if b, err := base64.StdEncoding.DecodeString(v); err == nil {
				data[k] = b
			}
		}
		s.secrets[name] = data
	}
	s.secretsSynced = true
	s.publishLocked()
}

type verdict struct {
	resource resource
	identity string
	// reason and message say why the definition is not in force; empty when it is.
	reason, message string
}

// publishLocked applies the definitions the resources and Secrets add up to.
func (s *Source) publishLocked() {
	// Only the first set waits for the Secrets. Later, Secrets that cannot be
	// read turn away the clients that name them and hold up nothing else.
	if !s.resourcesReady || !s.started && s.secretsWanted && !s.secretsSynced {
		return
	}
	s.started = true
	// The oldest resource keeps an identity two of them claim.
	names := make([]string, 0, len(s.resources))
	for name := range s.resources {
		names = append(names, name)
	}
	slices.SortFunc(names, func(a, b string) int {
		return cmp.Or(cmp.Compare(s.resources[a].Metadata.CreationTimestamp, s.resources[b].Metadata.CreationTimestamp),
			cmp.Compare(a, b))
	})

	var defs []clients.Client
	var verdicts []verdict
	claimed := map[string]string{}
	for _, name := range names {
		r := s.resources[name]
		c, reason, message := s.definitionLocked(name, r)
		if first, taken := claimed[c.Name]; taken {
			verdicts = append(verdicts, verdict{r, "", "Duplicate",
				fmt.Sprintf("%q already has the username %q", first, c.Name)})
			continue
		}
		claimed[c.Name] = name
		// A resource that cannot be honoured is still handed on, so the client
		// is turned away with its session kept rather than forgotten.
		defs = append(defs, c)
		verdicts = append(verdicts, verdict{r, c.Name, reason, message})
	}

	rejected := s.Apply(defs)
	for _, v := range verdicts {
		if why := rejected[v.identity]; v.reason == "" && why != "" {
			v.reason, v.message = "Rejected", why
		}
		s.report(v)
	}
	s.syncedOnce.Do(func() { close(s.synced) })
}

// definitionLocked is the definition a resource stands for. A reason says why
// it cannot be honoured, and the definition then lets nobody in.
func (s *Source) definitionLocked(name string, r resource) (c clients.Client, reason, message string) {
	var sp spec
	if err := json.Unmarshal(r.Spec, &sp); err != nil {
		return clients.Client{Name: name, UID: r.Metadata.UID, Disabled: true}, "Invalid", err.Error()
	}
	c = clients.Client{
		Name: cmp.Or(sp.Username, name), UID: r.Metadata.UID, Disabled: sp.Disabled, Certificate: sp.Certificate,
		Anonymous: sp.Anonymous, ClientIDs: sp.ClientIDs, Publish: sp.Publish, Subscribe: sp.Subscribe,
	}
	if p := sp.Password; p != nil {
		sources := 0
		for _, set := range []bool{p.Hash != "", p.HashSecretRef != nil, p.SecretRef != nil} {
			if set {
				sources++
			}
		}
		var err error
		switch {
		case sources != 1:
			err = fmt.Errorf("set exactly one of password.hash, hashSecretRef and secretRef")
		case p.Hash != "":
			c.Password = &clients.Password{Hash: p.Hash}
		case p.HashSecretRef != nil:
			var value []byte
			if value, err = s.secretLocked(*p.HashSecretRef); err == nil {
				c.Password = &clients.Password{Hash: string(value)}
			}
		default:
			var value []byte
			if value, err = s.secretLocked(*p.SecretRef); err == nil {
				sum := sha256.Sum256(value)
				c.Password = &clients.Password{SHA256: sum[:]}
			}
		}
		if err != nil {
			c.Password, c.Disabled = unusable(), true
			return c, "BadPassword", err.Error()
		}
	}
	if err := c.Validate(); err != nil {
		return c, "Invalid", err.Error()
	}
	return c, "", ""
}

func (s *Source) secretLocked(ref secretKey) ([]byte, error) {
	if !s.secretsSynced {
		return nil, fmt.Errorf("the Secrets cannot be read yet; check the service account may list them")
	}
	data, ok := s.secrets[ref.Name]
	if !ok {
		return nil, fmt.Errorf("no Secret %q with the label %s=true", ref.Name, SecretLabel)
	}
	value := data[ref.Key]
	if len(value) == 0 {
		return nil, fmt.Errorf("the Secret %q has no key %q", ref.Name, ref.Key)
	}
	return value, nil
}

// unusable is a password nothing matches.
func unusable() *clients.Password {
	sum := make([]byte, sha256.Size)
	_, _ = rand.Read(sum)
	return &clients.Password{SHA256: sum}
}

// report writes the Ready condition, when it says something new.
func (s *Source) report(v verdict) {
	want := condition{
		Type: "Ready", Status: "True", Reason: "InForce", Message: "the broker is applying this definition",
		ObservedGeneration: v.resource.Metadata.Generation,
		LastTransitionTime: time.Now().UTC().Format(time.RFC3339),
	}
	if v.reason != "" {
		want.Status, want.Reason, want.Message = "False", v.reason, v.message
		s.Logger.Warn("an MQTTClient is not in force", "name", v.resource.Metadata.Name, "reason", v.reason, "message", v.message)
	}
	for _, have := range v.resource.Status.Conditions {
		if have.Type == want.Type && have.Status == want.Status {
			if have.Reason == want.Reason && have.Message == want.Message && have.ObservedGeneration == want.ObservedGeneration {
				return
			}
			want.LastTransitionTime = have.LastTransitionTime
		}
	}
	path := "/apis/" + Group + "/" + Version + "/namespaces/" + s.Namespace + "/mqttclients/" + v.resource.Metadata.Name + "/status"
	// Off the watch: the API server's answer must not delay the next event.
	go func() {
		patch := map[string]any{"status": map[string]any{"conditions": []condition{want}}}
		if err := s.Client.MergePatch(s.ctx, path, patch); err != nil && s.ctx.Err() == nil {
			s.Logger.Warn("could not write the status of an MQTTClient", "name", v.resource.Metadata.Name, "error", err)
		}
	}()
}
