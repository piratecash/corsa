package domain

// LegacyMainnetID is only for local data import and decryption of existing profiles.
const LegacyMainnetID = "gazeta-devnet"

// A new generation lets the existing monotonic pin policy retain the old KID
// while learning the new one, even across a restart midway through an upgrade.
const MainnetLayerGeneration LayerGeneration = 2

func PublishedGeneration(network NetworkID) LayerGeneration {
	if network == MainnetID {
		return MainnetLayerGeneration
	}
	return FirstLayerGeneration
}
