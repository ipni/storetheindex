package policy

import (
	"fmt"
	"sync"

	"github.com/ipni/storetheindex/config"
	"github.com/ipni/storetheindex/peerutil"
	"github.com/libp2p/go-libp2p/core/peer"
)

type Policy struct {
	allow   peerutil.Policy
	publish peerutil.Policy
	// publishForProvider contains a publish policy for a specific provider.
	publishForProvider map[peer.ID]peerutil.Policy
	// signersForProvider contains, for a provider, the keys other than its
	// own that may sign its advertisements.
	signersForProvider map[peer.ID]map[peer.ID]struct{}
	rwmutex            sync.RWMutex
}

func New(cfg config.Policy) (*Policy, error) {
	allow, err := peerutil.NewPolicyStrings(cfg.Allow, cfg.Except)
	if err != nil {
		return nil, fmt.Errorf("bad allow policy: %s", err)
	}

	publish, err := peerutil.NewPolicyStrings(cfg.Publish, cfg.PublishExcept)
	if err != nil {
		return nil, fmt.Errorf("bad publish policy: %s", err)
	}

	var pubForProvider map[peer.ID]peerutil.Policy
	if len(cfg.PublishersForProvider) != 0 {
		pubForProvider = make(map[peer.ID]peerutil.Policy, len(cfg.PublishersForProvider))
		for i, pubPolicyCfg := range cfg.PublishersForProvider {
			providerID, err := peer.Decode(pubPolicyCfg.Provider)
			if err != nil {
				return nil, fmt.Errorf("error decoding provider id in publisher policy %d: %s", i+1, err)
			}
			pubPolicy, err := peerutil.NewPolicyStrings(pubPolicyCfg.Allow, pubPolicyCfg.Except)
			if err != nil {
				return nil, fmt.Errorf("bad publisher policy for provider %s: %s", pubPolicyCfg.Provider, err)
			}
			pubForProvider[providerID] = pubPolicy
		}
	}

	var signersForProvider map[peer.ID]map[peer.ID]struct{}
	if len(cfg.SignersForProvider) != 0 {
		signersForProvider = make(map[peer.ID]map[peer.ID]struct{}, len(cfg.SignersForProvider))
		for i, signersCfg := range cfg.SignersForProvider {
			providerID, err := peer.Decode(signersCfg.Provider)
			if err != nil {
				return nil, fmt.Errorf("error decoding provider id in signers policy %d: %s", i+1, err)
			}
			signers := signersForProvider[providerID]
			if signers == nil {
				signers = make(map[peer.ID]struct{}, len(signersCfg.Signers))
				signersForProvider[providerID] = signers
			}
			for _, s := range signersCfg.Signers {
				signerID, err := peer.Decode(s)
				if err != nil {
					return nil, fmt.Errorf("error decoding signer id in signers policy for provider %s: %s", signersCfg.Provider, err)
				}
				signers[signerID] = struct{}{}
			}
		}
	}

	return &Policy{
		allow:              allow,
		publish:            publish,
		publishForProvider: pubForProvider,
		signersForProvider: signersForProvider,
	}, nil
}

// Allowed returns true if the policy allows the peer to index content.
func (p *Policy) Allowed(peerID peer.ID) bool {
	p.rwmutex.RLock()
	defer p.rwmutex.RUnlock()
	return p.allow.Eval(peerID)
}

// PublishAllowed returns true if policy allows the publisher to publish
// advertisements for the identified provider, and the provider is allowed.
func (p *Policy) PublishAllowed(publisherID, providerID peer.ID) bool {
	p.rwmutex.RLock()
	defer p.rwmutex.RUnlock()

	// Publisher is always allowed to publish to self.
	if publisherID == providerID {
		return true
	}
	// Publisher may not publish advertisements for a provider that is not
	// allowed to register.
	if !p.allow.Eval(providerID) {
		return false
	}

	pubPolicy, found := p.publishForProvider[providerID]
	if !found {
		// Use default publish policy.
		pubPolicy = p.publish
	}
	return pubPolicy.Eval(publisherID)
}

// SignAllowed returns true if the policy allows the signer's key to sign
// advertisements for the identified provider: the signer is the provider, or
// is listed for it in SignersForProvider. The publish policy plays no part.
func (p *Policy) SignAllowed(signerID, providerID peer.ID) bool {
	if signerID == providerID {
		return true
	}
	p.rwmutex.RLock()
	defer p.rwmutex.RUnlock()
	_, ok := p.signersForProvider[providerID][signerID]
	return ok
}

// Allow alters the policy to allow the specified peer. Returns true if the
// policy needed to be updated.
func (p *Policy) Allow(peerIDs ...peer.ID) bool {
	p.rwmutex.Lock()
	defer p.rwmutex.Unlock()

	var updated bool
	for _, peerID := range peerIDs {
		if p.allow.SetPeer(peerID, true) {
			updated = true
		}
	}
	return updated
}

// Block alters the policy to not allow the specified peer.  Returns true if
// the policy needed to be updated.
func (p *Policy) Block(peerIDs ...peer.ID) bool {
	p.rwmutex.Lock()
	defer p.rwmutex.Unlock()

	var updated bool
	for _, peerID := range peerIDs {
		if p.allow.SetPeer(peerID, false) {
			updated = true
		}
	}
	return updated
}

// Copy copies another policy.
func (p *Policy) Copy(other *Policy) {
	p.rwmutex.Lock()
	defer p.rwmutex.Unlock()

	other.rwmutex.RLock()
	p.allow = peerutil.NewPolicy(other.allow.Default(), other.allow.Except()...)
	p.publish = peerutil.NewPolicy(other.publish.Default(), other.publish.Except()...)
	p.publishForProvider = nil
	if len(other.publishForProvider) != 0 {
		p.publishForProvider = make(map[peer.ID]peerutil.Policy, len(other.publishForProvider))
		for k, v := range other.publishForProvider {
			p.publishForProvider[k] = peerutil.NewPolicy(v.Default(), v.Except()...)
		}
	}
	p.signersForProvider = nil
	if len(other.signersForProvider) != 0 {
		p.signersForProvider = make(map[peer.ID]map[peer.ID]struct{}, len(other.signersForProvider))
		for k, v := range other.signersForProvider {
			signers := make(map[peer.ID]struct{}, len(v))
			for s := range v {
				signers[s] = struct{}{}
			}
			p.signersForProvider[k] = signers
		}
	}
	other.rwmutex.RUnlock()
}

// ToConfig converts a Policy into a config.Policy.
func (p *Policy) ToConfig() config.Policy {
	p.rwmutex.RLock()
	defer p.rwmutex.RUnlock()

	return config.Policy{
		Allow:         p.allow.Default(),
		Except:        p.allow.ExceptStrings(),
		Publish:       p.publish.Default(),
		PublishExcept: p.publish.ExceptStrings(),
	}
}

// Return true if no peers are allowed.
func (p *Policy) NoneAllowed() bool {
	return !p.allow.Any(true)
}
