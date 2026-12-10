package sink

import "golang.org/x/sys/unix"

func renameDirectoryNoReplace(sourceFD int, source string, targetFD int, target string) error {
	return unix.RenameatxNp(sourceFD, source, targetFD, target, unix.RENAME_EXCL)
}

func exchangeDirectories(sourceFD int, source string, targetFD int, target string) error {
	return unix.RenameatxNp(sourceFD, source, targetFD, target, unix.RENAME_SWAP)
}
