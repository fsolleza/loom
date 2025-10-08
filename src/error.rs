#[derive(Copy, Clone, Debug)]
pub enum LoomError {
	ChunkTail,
	MaxAddress,
	UncommittedAddress,
	PartitionNotInReader,
}
