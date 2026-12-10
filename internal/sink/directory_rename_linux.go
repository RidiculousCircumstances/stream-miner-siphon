package sink

import "golang.org/x/sys/unix"

func renameDirectoryNoReplace(sourceFD int, source string, targetFD int, target string) error {
	return unix.Renameat2(sourceFD, source, targetFD, target, unix.RENAME_NOREPLACE)
}

func exchangeDirectories(sourceFD int, source string, targetFD int, target string) error {
	return unix.Renameat2(sourceFD, source, targetFD, target, unix.RENAME_EXCHANGE)
}
