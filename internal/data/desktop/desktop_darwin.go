package desktop

import "os/exec"

func reveal(path string) error {
	return run(exec.Command("open", "-R", path))
}

func open(path string) error {
	return run(exec.Command("open", path))
}
