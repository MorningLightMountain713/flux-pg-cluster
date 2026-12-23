package identity

import (
	"context"
	"errors"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

// A cluster runs only from an encrypted (enterprise) specification: the
// specification carries the database passwords and SSL_PASSPHRASE, from which
// every key and certificate of the cluster, its CA's included, is derived. A
// public specification gives anyone the database and every member's identity.

var ErrPublicSpec = errors.New("the app's specification is public: its passwords and SSL_PASSPHRASE, " +
	"from which every certificate of the cluster is derived, are readable by anyone; " +
	"deploy it as an enterprise (encrypted) app")

// specPrivacyProblem decides from the Flux API's answer. Creating a cluster
// needs the answer to be "encrypted"; a running member stops only on a
// definite "public", never because the API could not be asked.
func specPrivacyProblem(encrypted bool, lookupErr error, creating bool) error {
	if lookupErr != nil {
		if creating {
			return errors.New("cannot confirm the app's specification is encrypted: " + lookupErr.Error())
		}
		return nil
	}
	if !encrypted {
		return ErrPublicSpec
	}
	return nil
}

func CheckSpecPrivacy(cfg *config.Config, creating bool) error {
	if cfg.FluxAPIURL == "" {
		return specPrivacyProblem(false, errors.New("no FLUX_API_URL"), creating)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	encrypted, err := fluxapi.New(cfg.FluxAPIURL).SpecEncrypted(ctx, cfg.AppName)
	if err != nil && !creating {
		pkglog.Warnf("cannot read the app's specification (%v); starting without confirming it is encrypted", err)
	}
	return specPrivacyProblem(encrypted, err, creating)
}
