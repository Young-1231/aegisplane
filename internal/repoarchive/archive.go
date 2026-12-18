package repoarchive

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
)

const (
	maxFileSize = 8 << 20
	maxArchive  = 64 << 20
	maxFiles    = 10000
)

var ErrTooLarge = errors.New("repository archive exceeds configured size limits")

type File struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	Mode   uint32 `json:"mode"`
	SHA256 string `json:"sha256"`
}

type Manifest struct {
	SHA256 string `json:"sha256"`
	Files  []File `json:"files"`
}

func Pack(repo string) ([]byte, []string, error) {
	cmd := exec.Command("git", "-C", repo, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	raw, err := cmd.Output()
	if err != nil {
		return nil, nil, fmt.Errorf("list repository files: %w", err)
	}
	paths := strings.Split(strings.TrimSuffix(string(raw), "\x00"), "\x00")
	if len(paths) == 1 && paths[0] == "" {
		paths = nil
	}
	sort.Strings(paths)
	root, err := os.OpenRoot(repo)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	var out bytes.Buffer
	writer := tar.NewWriter(&out)
	var skipped []string
	packed := 0
	for _, name := range paths {
		if excluded(name) {
			skipped = append(skipped, name+": excluded")
			continue
		}
		if !validName(name) {
			skipped = append(skipped, name+": invalid path")
			continue
		}
		parent := root
		var opened []*os.Root
		parts := strings.Split(name, "/")
		for _, part := range parts[:len(parts)-1] {
			info, err := parent.Lstat(part)
			if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				for _, child := range opened {
					_ = child.Close()
				}
				skipped = append(skipped, name+": unsafe parent path")
				parent = nil
				break
			}
			child, err := parent.OpenRoot(part)
			if err != nil {
				for _, openedRoot := range opened {
					_ = openedRoot.Close()
				}
				skipped = append(skipped, name+": unsafe parent path")
				parent = nil
				break
			}
			opened = append(opened, child)
			parent = child
		}
		if parent == nil {
			continue
		}
		info, err := parent.Lstat(parts[len(parts)-1])
		if errors.Is(err, os.ErrNotExist) {
			for _, child := range opened {
				_ = child.Close()
			}
			continue
		}
		if err != nil {
			for _, child := range opened {
				_ = child.Close()
			}
			return nil, skipped, err
		}
		if !info.Mode().IsRegular() {
			skipped = append(skipped, name+": not a regular file")
			for _, child := range opened {
				_ = child.Close()
			}
			continue
		}
		if info.Size() > maxFileSize {
			skipped = append(skipped, name+": exceeds 8 MiB")
			for _, child := range opened {
				_ = child.Close()
			}
			continue
		}
		padded := (info.Size() + 511) / 512 * 512
		if packed >= maxFiles || int64(out.Len())+1024+padded+512+int64(2*len(name)) > maxArchive {
			skipped = append(skipped, name+": archive limit exceeded")
			for _, child := range opened {
				_ = child.Close()
			}
			continue
		}
		mode := int64(0644)
		if info.Mode()&0111 != 0 {
			mode = 0755
		}
		header := &tar.Header{Name: name, Mode: mode, Size: info.Size(), ModTime: time.Unix(0, 0), Typeflag: tar.TypeReg, Format: tar.FormatPAX}
		if err := writer.WriteHeader(header); err != nil {
			for _, child := range opened {
				_ = child.Close()
			}
			return nil, skipped, err
		}
		f, err := parent.OpenFile(parts[len(parts)-1], os.O_RDONLY|syscall.O_NOFOLLOW, 0)
		if err != nil {
			for _, child := range opened {
				_ = child.Close()
			}
			return nil, skipped, err
		}
		_, copyErr := io.CopyN(writer, f, info.Size())
		closeErr := f.Close()
		for _, child := range opened {
			_ = child.Close()
		}
		if err := errors.Join(copyErr, closeErr); err != nil {
			return nil, skipped, err
		}
		packed++
		if out.Len() > maxArchive {
			skipped = append(skipped, name+": archive limit exceeded")
			return nil, skipped, errors.New("repository archive exceeds 64 MiB")
		}
	}
	if err := writer.Close(); err != nil {
		return nil, skipped, err
	}
	if out.Len() > maxArchive {
		return nil, skipped, errors.New("repository archive exceeds 64 MiB")
	}
	return out.Bytes(), skipped, nil
}

func excluded(name string) bool {
	clean := path.Clean(name)
	for _, part := range strings.Split(clean, "/") {
		lower := strings.ToLower(part)
		if lower == ".git" || lower == ".aws" || lower == ".ssh" || lower == ".kube" || lower == ".docker" || lower == "node_modules" || lower == "__pycache__" || lower == ".venv" || lower == "venv" || lower == "target" || lower == "dist" || lower == "build" {
			return true
		}
	}
	base := strings.ToLower(path.Base(clean))
	if strings.HasPrefix(base, ".env") || strings.HasSuffix(base, ".pem") || strings.HasSuffix(base, ".key") || strings.HasSuffix(base, ".p12") || strings.HasSuffix(base, ".pfx") || strings.Contains(base, "credential") || strings.Contains(base, "secret") || strings.Contains(base, "service-account") || base == "id_rsa" || base == "id_ed25519" || base == ".npmrc" || base == ".pypirc" || base == ".netrc" {
		return true
	}
	return false
}

func validName(name string) bool {
	drivePath := len(name) >= 2 && ((name[0] >= 'a' && name[0] <= 'z') || (name[0] >= 'A' && name[0] <= 'Z')) && name[1] == ':'
	return name != "" && !drivePath && !strings.ContainsRune(name, '\\') && !path.IsAbs(name) && path.Clean(name) == name && name != "." && !strings.HasPrefix(name, "../")
}

func Unpack(r io.Reader, destination string) (manifest Manifest, err error) {
	hash := sha256.New()
	limited := &io.LimitedReader{R: r, N: maxArchive + 1}
	archive := io.TeeReader(limited, hash)
	parent, base := filepath.Dir(destination), filepath.Base(destination)
	if base == "." || base == string(filepath.Separator) || base == "" {
		return manifest, errors.New("invalid repository destination")
	}
	if err := os.MkdirAll(parent, 0700); err != nil {
		return manifest, err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return manifest, err
	}
	defer root.Close()
	stage := fmt.Sprintf(".%s.stage-%d", base, time.Now().UnixNano())
	if err := root.Mkdir(stage, 0700); err != nil {
		return manifest, err
	}
	defer func() {
		if err != nil {
			_ = root.RemoveAll(stage)
		}
	}()
	staging, err := root.OpenRoot(stage)
	if err != nil {
		return manifest, err
	}
	manifest.Files, err = unpackEntries(staging, archive)
	closeErr := staging.Close()
	if err = errors.Join(err, closeErr); err != nil {
		return manifest, err
	}
	if _, err = io.Copy(io.Discard, archive); err != nil {
		return manifest, err
	}
	if limited.N == 0 {
		return manifest, fmt.Errorf("repository archive exceeds 64 MiB: %w", ErrTooLarge)
	}
	manifest.SHA256 = hex.EncodeToString(hash.Sum(nil))
	backup := fmt.Sprintf(".%s.backup-%d", base, time.Now().UnixNano())
	info, statErr := root.Lstat(base)
	if statErr == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return manifest, errors.New("repository destination must be a directory")
		}
		if err := root.Rename(base, backup); err != nil {
			return manifest, err
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return manifest, statErr
	}
	if err := root.Rename(stage, base); err != nil {
		if statErr == nil {
			_ = root.Rename(backup, base)
		}
		return manifest, err
	}
	if statErr == nil {
		if err := root.RemoveAll(backup); err != nil {
			return manifest, err
		}
	}
	return manifest, nil
}

func unpackEntries(root *os.Root, archive io.Reader) ([]File, error) {
	reader := tar.NewReader(archive)
	seen := make(map[string]byte)
	entries := make(map[string]struct{})
	var files []File
	var total int64
	count := 0
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		count++
		if count > maxFiles || !validName(header.Name) {
			return nil, errors.New("invalid or excessive repository archive entry")
		}
		name := path.Clean(header.Name)
		kind := byte('f')
		if header.Typeflag == tar.TypeDir {
			kind = 'd'
		} else if header.Typeflag != tar.TypeReg && header.Typeflag != tar.TypeRegA {
			return nil, fmt.Errorf("unsupported archive entry type for %q", name)
		}
		if _, ok := entries[name]; ok {
			return nil, fmt.Errorf("duplicate archive path %q", name)
		}
		for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
			if seen[parent] == 'f' {
				return nil, fmt.Errorf("path type conflict at %q", parent)
			}
			if _, ok := seen[parent]; !ok {
				seen[parent] = 'd'
			}
		}
		if kind == 'f' {
			if prior, ok := seen[name]; ok && prior != kind {
				return nil, fmt.Errorf("path type conflict at %q", name)
			}
			if header.Size < 0 || header.Size > maxFileSize || total+header.Size > maxArchive {
				return nil, fmt.Errorf("repository archive file exceeds 8 MiB or total exceeds 64 MiB: %w", ErrTooLarge)
			}
			total += header.Size
			if err := root.MkdirAll(path.Dir(name), 0755); err != nil {
				return nil, err
			}
			file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, safeMode(header.Mode))
			if err != nil {
				return nil, err
			}
			h := sha256.New()
			_, copyErr := io.Copy(io.MultiWriter(file, h), reader)
			closeErr := file.Close()
			if err := errors.Join(copyErr, closeErr); err != nil {
				return nil, err
			}
			files = append(files, File{Path: name, Size: header.Size, Mode: uint32(safeMode(header.Mode)), SHA256: hex.EncodeToString(h.Sum(nil))})
		} else {
			if header.Size != 0 {
				return nil, errors.New("directory entries must be empty")
			}
			if prior, ok := seen[name]; ok && prior != kind {
				return nil, fmt.Errorf("path type conflict at %q", name)
			}
			if err := root.MkdirAll(name, 0755); err != nil {
				return nil, err
			}
		}
		entries[name] = struct{}{}
		seen[name] = kind
	}
	return files, nil
}

func safeMode(mode int64) os.FileMode {
	if mode&0111 != 0 {
		return 0755
	}
	return 0644
}
