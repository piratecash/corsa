package domain

// LegacyMainnetID is only for protocol 32 encodings and persisted objects.
// Never try it as a second verification domain after an authentication error.
const LegacyMainnetID = "gazeta-devnet"

func PeerNetwork(version int) NetworkID {
	if version == 32 {
		return LegacyMainnetID
	}
	return MainnetID
}

// A new generation lets the existing monotonic pin policy retain the old KID
// while learning the new one, even across a restart midway through an upgrade.
const MainnetLayerGeneration LayerGeneration = 2

func PublishedGeneration(network NetworkID) LayerGeneration {
	if network == MainnetID {
		return MainnetLayerGeneration
	}
	return FirstLayerGeneration
}

const DatagramVersion32 DatagramVersion = 2

func (n NetworkID) DatagramVersion() DatagramVersion {
	if n == LegacyMainnetID {
		return DatagramVersion32
	}
	return DatagramHeaderVersion
}
func (v DatagramVersion) Network(local NetworkID) NetworkID {
	if local == MainnetID && v == DatagramVersion32 {
		return LegacyMainnetID
	}
	return local
}
