package encoder

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"sync"
)

type ffmpegProcess struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
	log   *slog.Logger

	mu     sync.Mutex
	closed bool
}

// FFmpegStarter returns a StartFunc that launches the real binary.
// argsFor receives the restart count so the caller can switch on
// append_list and start_number.
func FFmpegStarter(bin string, argsFor func(restart int) []string, log *slog.Logger) StartFunc {
	return func(ctx context.Context, restart int) (Process, error) {
		args := argsFor(restart)
		// Deliberately not exec.CommandContext: cancelling the context
		// must not SIGKILL an encoder mid-flush. Close() owns the
		// lifecycle, and it closes stdin first.
		cmd := exec.Command(bin, args...)

		stdin, err := cmd.StdinPipe()
		if err != nil {
			return nil, fmt.Errorf("stdin pipe: %w", err)
		}
		stderr, err := cmd.StderrPipe()
		if err != nil {
			return nil, fmt.Errorf("stderr pipe: %w", err)
		}

		if err := cmd.Start(); err != nil {
			return nil, fmt.Errorf("start %s: %w", bin, err)
		}
		log.Info("encoder started", "pid", cmd.Process.Pid, "restart", restart)

		go func() {
			scanner := bufio.NewScanner(stderr)
			for scanner.Scan() {
				// ffmpeg writes warnings here constantly, so this is
				// Debug — but it is the only place its complaints
				// exist, so it is not discarded.
				log.Debug("ffmpeg", "line", scanner.Text())
			}
		}()

		return &ffmpegProcess{cmd: cmd, stdin: stdin, log: log}, nil
	}
}

func (p *ffmpegProcess) Write(b []byte) (int, error) { return p.stdin.Write(b) }

func (p *ffmpegProcess) CloseInput() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	return p.stdin.Close()
}

func (p *ffmpegProcess) Wait() error { return p.cmd.Wait() }

func (p *ffmpegProcess) Kill() error {
	_ = p.CloseInput()
	if p.cmd.Process == nil {
		return nil
	}
	return p.cmd.Process.Kill()
}
