package plugins

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/outflareai/outflare/integrations"
)

func Command(ctx context.Context, args []string, output io.Writer) error {
	if len(args) == 0 {
		_, err := fmt.Fprintln(output, "Usage: outflare plugin init DIR | check PACKAGE | test PACKAGE | pack DIR PACKAGE")
		return err
	}
	switch args[0] {
	case "init":
		if len(args) != 2 {
			return errors.New("usage: outflare plugin init DIR")
		}
		return initExample(args[1])
	case "check", "test":
		if len(args) != 2 {
			return errors.New("usage: outflare plugin " + args[0] + " PACKAGE")
		}
		data, err := readFile(args[1], MaxPackage)
		if err != nil {
			return err
		}
		p, err := Validate(data)
		if err != nil {
			return err
		}
		r, err := NewRuntime(ctx)
		if err != nil {
			return err
		}
		defer r.Close(ctx)
		if err := r.Check(ctx, p); err != nil {
			return err
		}
		_, err = fmt.Fprintf(output, "%s %s %s\n", p.ConnectorID(), p.Version, p.Digest)
		return err
	case "pack":
		if len(args) != 3 {
			return errors.New("usage: outflare plugin pack DIR PACKAGE")
		}
		return packDir(ctx, args[1], args[2])
	default:
		return errors.New("unknown plugin command")
	}
}

func initExample(dest string) error {
	if err := os.Mkdir(dest, 0755); err != nil {
		return err
	}
	for _, name := range []string{"main.go", "plugin.json", "tests.json", "LICENSE"} {
		b, err := fs.ReadFile(integrations.PluginExample, "plugins/example/"+name)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dest, name), b, 0644); err != nil {
			return err
		}
	}
	return nil
}

func readFile(name string, limit int) ([]byte, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() > int64(limit) {
		return nil, invalid("expected a regular file within the size limit")
	}
	b, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err == nil && len(b) > limit {
		return nil, invalid("file exceeds size limit")
	}
	return b, err
}

func packDir(ctx context.Context, source, output string) error {
	files := map[string][]byte{}
	for _, name := range []string{"plugin.json", "connector.wasm", "manifest.yaml", "tests.yaml", "tests.json", "logo.png", "LICENSE"} {
		b, err := readFile(filepath.Join(source, name), MaxPackage)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		files[name] = b
	}
	data, err := Pack(files)
	if err != nil {
		return err
	}
	r, err := NewRuntime(ctx)
	if err != nil {
		return err
	}
	defer r.Close(ctx)
	p, err := Validate(data)
	if err != nil {
		return err
	}
	if err := r.Check(ctx, p); err != nil {
		return err
	}
	f, err := os.OpenFile(output, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Close())
}
