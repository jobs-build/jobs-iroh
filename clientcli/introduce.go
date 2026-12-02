package clientcli

import (
	"context"
	"errors"
	"fmt"

	irohkey "github.com/tmc/go-iroh/key"
	"github.com/urfave/cli/v2"

	"github.com/jobs-build/jobs-iroh/introduction"
	"github.com/jobs-build/jobs-iroh/tui"
)

// Who this client is to a server. A client keeps one key (client.key in its
// data directory) and introduces every connection with it: see package
// introduction. A jobs-server verifies the introduction and serves whoever
// comes; a gateway serves the person the key is registered to.

// dataDirKeyFlag is --data-dir on the commands that need the data directory
// for the kept key only (watch, logs, status, diagnose, delete, retry, admin,
// tui): they open no store and take no store lock.
func dataDirKeyFlag() cli.Flag {
	return &cli.StringFlag{Name: "data-dir", EnvVars: []string{"JOBS_DATA_DIR"}, Value: defaultDataDir(),
		Usage: "client data directory: its client.key is the key this client introduces itself with"}
}

// clientKey returns the kept key of the command's data directory, making it
// at first use. Each command loads it once and hands it to its dials.
func clientKey(c *cli.Context) (irohkey.SecretKey, error) {
	return loadClientKey(c.String("data-dir"))
}

func loadClientKey(dataDir string) (irohkey.SecretKey, error) {
	if dataDir == "" {
		dataDir = defaultDataDir()
	}
	return introduction.LoadOrCreateKey(dataDir)
}

// keyCmd prints the kept key's endpoint ID — what a person registers with a
// gateway — making the key when there is none. Stdout carries the 64 hex
// characters and a newline, nothing else, so `$(jobs-client key)` works.
func keyCmd() *cli.Command {
	return &cli.Command{
		Name:  "key",
		Usage: "print the ID of this client's key (client.key in the data directory), making the key at first use",
		Flags: []cli.Flag{dataDirKeyFlag()},
		Action: func(c *cli.Context) error {
			sk, err := clientKey(c)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(c.App.Writer, sk.Public().String())
			return err
		},
	}
}

// notServedError is a command a gateway does not serve. The client says so
// itself and sends nothing: a gateway serves a client's own requests
// (submit, watch, logs, cancel; push and pull), not the server's admin
// surface.
type notServedError struct{ command string }

func (e *notServedError) Error() string { return e.command + " is not served by a gateway" }

// dialCmd dials alpn for the command c, introduced with the kept key of
// its data directory.
func dialCmd(ctx context.Context, c *cli.Context, alpn string) (*apiConn, error) {
	key, err := clientKey(c)
	if err != nil {
		return nil, err
	}
	return dialAPI(ctx, c.String("server"), c.StringSlice("addr"), alpn, key)
}

// dialServerOnly is dialCmd on the admin ALPN for a command only a
// jobs-server serves (status, diagnose, delete, retry, admin …): at a
// gateway the connection is closed with nothing but the introduction sent,
// and the error names the command.
func dialServerOnly(ctx context.Context, c *cli.Context, command string) (*apiConn, error) {
	ac, err := dialCmd(ctx, c, alpnAdmin)
	if err != nil {
		return nil, err
	}
	if ac.gateway {
		ac.Close()
		return nil, &notServedError{command: command}
	}
	return ac, nil
}

// ErrorLine is the line jobs-client's main prints for a command's error.
// Two errors are the client's own sentences, not "error: …": a server that
// refused this client — the reason is the server's, for the person, printed
// verbatim wherever in the chain it is — and a command a gateway does not
// serve.
func ErrorLine(err error) string {
	if r, ok := introduction.AsRefusal(err); ok {
		return "jobs-client: the server refused this client: " + r.Reason
	}
	var ns *notServedError
	if errors.As(err, &ns) {
		return "jobs-client: " + ns.Error()
	}
	if errors.Is(err, tui.ErrGateway) {
		return "jobs-client: " + tui.ErrGateway.Error()
	}
	return "error: " + err.Error()
}
