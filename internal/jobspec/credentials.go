package jobspec

import (
	"github.com/dbsmedya/goarchive/v3/internal/config"
	"gopkg.in/yaml.v3"
)

// credentialKeys reads which credential keys each block holds once anchors and merge keys apply (LGP-1, spec §2),
// which the decoded values cannot show: a key present but empty or null. It walks the file as the decoder reads it,
// with effectiveValue at each level: root, then source, destination or replication, then servers, then each server.
// A null server item, which the decoder drops, is skipped, so Servers[i] is the decoded server i.
func credentialKeys(top *yaml.Node) config.CredentialBlocks {
	keys := config.CredentialBlocks{
		Source:      blockKeys(effectiveValue(top, "source")),
		Destination: blockKeys(effectiveValue(top, "destination")),
	}
	servers := effectiveValue(effectiveValue(top, "replication"), "servers")
	if servers == nil {
		return keys
	}
	for servers.Kind == yaml.AliasNode {
		servers = servers.Alias
	}
	if servers.Kind != yaml.SequenceNode {
		return keys
	}
	for _, item := range servers.Content {
		for item.Kind == yaml.AliasNode {
			item = item.Alias
		}
		if item.Kind == yaml.ScalarNode && item.ShortTag() == "!!null" {
			continue
		}
		keys.Servers = append(keys.Servers, blockKeys(item))
	}
	return keys
}

// blockKeys is the credential keys mapping n holds.
func blockKeys(n *yaml.Node) config.CredentialKeys {
	return config.CredentialKeys{
		User:         effectiveValue(n, "user") != nil,
		Password:     effectiveValue(n, "password") != nil,
		LoginPath:    effectiveValue(n, "login_path") != nil,
		PasswordFile: effectiveValue(n, "password_file") != nil,
	}
}

// effectiveValue is the value the decoder gives key in mapping n, or nil when n holds no such key or is not a
// mapping. A key written in n wins; then each mapping a merge key brings, in order, the first holding the key, its own
// merge keys included. Aliases are followed for the mapping, the merge operands and the key names.
func effectiveValue(n *yaml.Node, key string) *yaml.Node {
	if n == nil {
		return nil
	}
	for n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	if n.Kind != yaml.MappingNode {
		return nil
	}
	var merge *yaml.Node
	for i := 0; i+1 < len(n.Content); i += 2 {
		k := n.Content[i]
		switch {
		case isMergeKey(k):
			merge = n.Content[i+1]
		case scalarKey(k).Value == key:
			return n.Content[i+1]
		}
	}
	if merge == nil {
		return nil
	}
	for merge.Kind == yaml.AliasNode {
		merge = merge.Alias
	}
	if merge.Kind != yaml.SequenceNode {
		return effectiveValue(merge, key)
	}
	for _, item := range merge.Content {
		if v := effectiveValue(item, key); v != nil {
			return v
		}
	}
	return nil
}
