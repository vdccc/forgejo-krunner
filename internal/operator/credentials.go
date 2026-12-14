package operator

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	api "github.com/vdccc/forgejo-krunner/api/v1alpha1"
	"github.com/vdccc/forgejo-krunner/internal/forgejoapi"
	"github.com/vdccc/forgejo-krunner/internal/operator/workload"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (s *state) ca(name string) ([]byte, error) {
	if name == "" {
		return nil, nil
	}
	var src corev1.ConfigMap
	if err := s.reader.Get(s.ctx, client.ObjectKey{Namespace: s.CredentialNamespace, Name: name}, &src); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, blocked("InvalidCA", "Restore the instance CA ConfigMap with ca.crt in the credential namespace")
		}
		return nil, err
	}
	data := []byte(src.Data["ca.crt"])
	if !x509.NewCertPool().AppendCertsFromPEM(data) {
		return nil, blocked("InvalidCA", "Instance ca.crt must contain a PEM certificate")
	}
	return data, nil
}

func (s *state) credentials() error {
	ca, err := s.ca(s.instance.Spec.CAConfigMapName)
	if err != nil {
		return err
	}
	cfg := &s.config
	cm := &corev1.ConfigMap{ObjectMeta: s.ownedMeta(cfg.RunnerNamespace, cfg.Names.Runner+"-ca")}
	if len(ca) > 0 {
		cm.Data = map[string]string{"ca.crt": string(ca)}
		if err = s.apply(cm); err != nil {
			return err
		}
		cfg.CAConfigMap = cm.Name
	} else if err = s.remove(cm); err != nil {
		return err
	}
	cfg.Revision = fmt.Sprintf("%x/", sha256.Sum256(ca))
	if !s.runner.Spec.Registration.Managed {
		return s.existing()
	}
	return s.managed()
}

func (s *state) invalidIdentity() error {
	if err := s.pause(); err != nil {
		return err
	}
	return blocked("InvalidCredentials", "Restore the runner Secret with its token and approved identity; check the UUID and Secret ownership")
}

func (s *state) existing() error {
	f := s.runner
	ref := f.Spec.Registration.ExistingSecret
	var sec corev1.Secret
	if err := s.reader.Get(s.ctx, client.ObjectKey{Namespace: f.Namespace, Name: ref.Name}, &sec); err != nil {
		if apierrors.IsNotFound(err) {
			return s.invalidIdentity()
		}
		return err
	}
	uuid := s.config.RunnerUUID
	// A legacy token-only Secret uses the administrator-approved UUID. A
	// supplied identity, including an empty field, must never override it.
	given, hasUUID := sec.Data["uuid"]
	if uuid == "" || (hasUUID && strings.TrimSpace(string(given)) != uuid) ||
		strings.TrimSpace(string(sec.Data["token"])) == "" || sec.DeletionTimestamp != nil || sec.Labels[workload.OwnerLabel] != "" {
		return s.invalidIdentity()
	}
	reg := f.Status.Registration
	if reg != nil && reg.UUID != uuid {
		return s.invalidIdentity()
	}
	if reg == nil {
		// Persist the claim name first so deletion can resume after any crash.
		sum := sha256.Sum256([]byte(strings.ToLower(uuid)))
		reg = &api.RegistrationStatus{UUID: uuid, ClaimName: fmt.Sprintf("krunner-claim-%x", sum[:16])}
		f.Status.Registration = reg
		if err := s.Status().Update(s.ctx, f); err != nil {
			return err
		}
	}
	claim := &corev1.ConfigMap{ObjectMeta: s.ownedMeta(s.CredentialNamespace, reg.ClaimName)}
	var held corev1.ConfigMap
	err := s.reader.Get(s.ctx, client.ObjectKeyFromObject(claim), &held)
	if apierrors.IsNotFound(err) {
		if err = s.Create(s.ctx, claim); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if s.check(&held) != nil || held.DeletionTimestamp != nil {
		if err := s.pause(); err != nil {
			return err
		}
		// A competing CR can relinquish this credential without our CR changing.
		return &pending{"IdentityInUse", "Delete the duplicate or wait for the other runner to release its UUID; retrying", time.Minute}
	}
	s.config.TokenSecret = ref.Name
	s.config.Revision += string(sec.UID) + "/" + sec.ResourceVersion
	return nil
}

func (s *state) remote(reg *api.RegistrationStatus) (*forgejoapi.Client, error) {
	var pat corev1.Secret
	if err := s.reader.Get(s.ctx, client.ObjectKey{Namespace: s.CredentialNamespace, Name: reg.InstanceCredentialSecretName}, &pat); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, blocked("InvalidAPICredential", "Restore the API Secret with a token key in the operator credential namespace")
		}
		return nil, err
	}
	ca, err := s.ca(reg.CAConfigMapName)
	if err != nil {
		return nil, err
	}
	c, err := forgejoapi.New(s.runner.Status.BaseURL, string(pat.Data["token"]), ca)
	if err != nil {
		return nil, blocked("InvalidAPICredential", "Check the API Secret token, trusted URL and CA bundle")
	}
	return c, nil
}

func (s *state) managed() error {
	f := s.runner
	reg := f.Status.Registration
	if reg == nil {
		// Committing POST intent itself emits a watch event. Do not retry every
		// such event if the server categorically rejected the previous request.
		if rejected := meta.FindStatusCondition(f.Status.Conditions, "RegistrationRejected"); rejected != nil {
			if delay := time.Until(rejected.LastTransitionTime.Add(time.Minute)); delay > 0 && rejected.ObservedGeneration == f.Generation {
				return &pending{"RegistrationRejected", rejected.Message, delay}
			}
			meta.RemoveStatusCondition(&f.Status.Conditions, "RegistrationRejected")
		}
		// Check the credential name before contacting Forgejo. Never generate a
		// remote registration for a Secret that this reconciler cannot create.
		target := secretMeta(f.Namespace, s.config.Names.Runner+"-credentials")
		if err := s.reader.Get(s.ctx, client.ObjectKeyFromObject(target), target); err == nil {
			if target.DeletionTimestamp != nil {
				return wait("Rotating", "Waiting for old credential deletion")
			}
			return blocked("OwnershipConflict", "The intended runner credential name is occupied")
		} else if !apierrors.IsNotFound(err) {
			return err
		}
		reg = &api.RegistrationStatus{
			Attempt: "krunner:" + string(f.UID) + ":" + rand.Text(), Revision: f.Spec.CredentialRevision,
			CredentialSecretName:         s.config.Names.Runner + "-credentials",
			InstanceCredentialSecretName: s.grant.APITokenSecretName, CAConfigMapName: s.instance.Spec.CAConfigMapName,
		}
		c, err := s.remote(reg)
		if err != nil {
			return err
		}
		reg.RepoID, err = c.RepositoryID(s.ctx, f.Spec.Repository)
		if err != nil {
			return &pending{"ForgejoUnavailable", "Check Forgejo connectivity, CA and repository API access; retrying", time.Minute}
		}
		// Commit intent with optimistic concurrency before the only non-idempotent
		// operation. A crash or lost response always enters the recovery path.
		f.Status.Registration = reg
		if err = s.Status().Update(s.ctx, f); err != nil {
			return err
		}
		created, err := c.Create(s.ctx, f.Spec.Repository, s.config.Names.Runner, reg.Attempt)
		if errors.Is(err, forgejoapi.ErrCreateRejected) {
			f.Status.Registration = nil
			const msg = "Verify Forgejo repository owner permissions and Actions settings"
			s.condition("RegistrationRejected", true, "Rejected", msg)
			return &pending{"RegistrationRejected", msg, time.Minute}
		}
		if err != nil {
			return wait("RegistrationUncertain", "Checking Forgejo for the recorded registration attempt")
		}
		sec := &corev1.Secret{ObjectMeta: s.ownedMeta(f.Namespace, reg.CredentialSecretName), Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{"uuid": []byte(created.UUID), "token": []byte(created.Token), "id": []byte(strconv.FormatInt(created.ID, 10)), "attempt": []byte(reg.Attempt)}}
		if err = s.Create(s.ctx, sec); err != nil {
			return err
		}
	}
	// Changing the admin Secret name does not replace the runner. Remember
	// the approved reference for eventual cleanup, never the token itself.
	reg = f.Status.Registration
	reg.InstanceCredentialSecretName = s.grant.APITokenSecretName
	reg.CAConfigMapName = s.instance.Spec.CAConfigMapName
	var cred corev1.Secret
	err := s.reader.Get(s.ctx, client.ObjectKey{Namespace: f.Namespace, Name: reg.CredentialSecretName}, &cred)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err == nil {
		if err = s.check(&cred); err != nil {
			return err
		}
		id, parseErr := strconv.ParseInt(string(cred.Data["id"]), 10, 64)
		uuid := string(cred.Data["uuid"])
		if parseErr != nil || id < 1 || uuid == "" || string(cred.Data["attempt"]) != reg.Attempt || len(cred.Data["token"]) == 0 || (reg.RunnerID != 0 && (reg.RunnerID != id || reg.UUID != uuid)) {
			return s.invalidIdentity()
		}
		reg.UUID = uuid
		reg.RunnerID = id
	}
	if reg.Revision != f.Spec.CredentialRevision || apierrors.IsNotFound(err) {
		if err := s.drain(); err != nil {
			return err
		}
		if reg.Revision == f.Spec.CredentialRevision && reg.RunnerID == 0 {
			c, e := s.remote(reg)
			if e != nil {
				return e
			}
			hits, e := c.FindAttempt(s.ctx, f.Spec.Repository, reg.Attempt)
			if e != nil {
				return &pending{"ForgejoUnavailable", "Check Forgejo connectivity and Actions API access; retrying the recorded attempt lookup", time.Minute}
			}
			if len(hits) != 1 || hits[0].RepoID != reg.RepoID {
				return blocked("RegistrationUncertain", "Cannot prove registration outcome; inspect Forgejo before incrementing credentialRevision")
			}
			return blocked("RegistrationUncertain", "Runner was created but token is unavailable; increment credentialRevision to replace it")
		}
		if err := s.retire(reg, true); err != nil {
			return err
		}
		f.Status.Registration = nil
		return wait("Rotating", "Old registration removed; preparing a new identity")
	}
	s.config.RunnerUUID = reg.UUID
	s.config.TokenSecret = reg.CredentialSecretName
	s.config.Revision += string(cred.UID) + "/" + cred.ResourceVersion
	return nil
}

// retire never sends a token to a URL read from an untrusted runner spec.
// The operator-admin can explicitly orphan a single UID during deletion.
func (s *state) retire(reg *api.RegistrationStatus, rotating bool) error {
	f := s.runner
	var i api.ForgejoInstance
	err := s.reader.Get(s.ctx, client.ObjectKey{Name: f.Spec.InstanceRef}, &i)
	if apierrors.IsNotFound(err) {
		return blocked("CleanupBlocked", "Instance missing: restore its name and URL, verify remote cleanup, then have an admin annotate the instance with "+orphanAnnotation+"="+string(f.UID))
	}
	if err != nil {
		return err
	}
	if i.Spec.BaseURL != f.Status.BaseURL {
		return blocked("CleanupBlocked", "Restore the original instance URL before cleanup")
	}
	// A replacement instance can acknowledge manual cleanup, but can never
	// authorize API requests for a previous instance or bypass a rotation.
	if rotating || i.Annotations[orphanAnnotation] != string(f.UID) {
		if i.UID != f.Status.InstanceUID {
			return blocked("CleanupBlocked", "Instance replaced: verify remote cleanup, then have an admin annotate the instance with "+orphanAnnotation+"="+string(f.UID))
		}
		c, err := s.remote(reg)
		if err != nil {
			return err
		}
		if reg.RunnerID == 0 {
			actual, e := c.RepositoryID(s.ctx, f.Spec.Repository)
			if e != nil {
				return e
			}
			if actual != reg.RepoID {
				return blocked("CleanupBlocked", "Repository identity has changed")
			}
			hits, err := c.FindAttempt(s.ctx, f.Spec.Repository, reg.Attempt)
			if err != nil {
				return err
			}
			if len(hits) > 1 || len(hits) == 1 && hits[0].RepoID != reg.RepoID {
				return blocked("CleanupBlocked", "Cannot verify ownership of remote registration")
			}
			if len(hits) == 1 {
				reg.RunnerID, reg.UUID = hits[0].ID, hits[0].UUID
			}
		}
		if reg.RunnerID != 0 {
			if err := c.DeleteOwned(s.ctx, f.Spec.Repository, reg.RepoID, reg.RunnerID, reg.UUID, reg.Attempt); err != nil {
				return err
			}
		}
	}
	if rotating {
		return s.remove(&corev1.Secret{ObjectMeta: s.ownedMeta(f.Namespace, reg.CredentialSecretName)})
	}
	return nil
}
