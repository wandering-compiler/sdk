package azblob

// SmallBlocksForTest pushes any file larger than single bytes through the
// block path, in blocks of block bytes, until the returned func restores the
// production sizes.
func SmallBlocksForTest(single, block int64) (restore func()) {
	prevSingle, prevBlock := singlePutMax, blockSize
	singlePutMax, blockSize = single, block
	return func() { singlePutMax, blockSize = prevSingle, prevBlock }
}
