package objstore

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

const BundleFormat = "aegis.bundle.v1"

type Config struct {
	Endpoint, AccessKey, SecretKey, Bucket string
	UseSSL                                 bool
}

type Store struct {
	client *minio.Client
	bucket string
}

func New(c Config) (*Store, error) {
	if c.Endpoint == "" || c.Bucket == "" {
		return nil, errors.New("objstore requires endpoint and bucket")
	}
	cl, err := minio.New(c.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(c.AccessKey, c.SecretKey, ""),
		Secure: c.UseSSL,
	})
	if err != nil {
		return nil, err
	}
	return &Store{client: cl, bucket: c.Bucket}, nil
}

type FileMeta struct {
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
}

type BundleManifest struct {
	Format             string              `json:"format"`
	TenantID           string              `json:"tenant_id"`
	ActorUID           string              `json:"actor_uid"`
	ManifestID         string              `json:"manifest_id"`
	RuntimeFingerprint string              `json:"runtime_fingerprint"`
	Epoch              uint64              `json:"epoch"`
	CreatedAt          time.Time           `json:"created_at"`
	Files              map[string]FileMeta `json:"files"`
}

type UploadResult struct {
	Bucket, KeyPrefix, ETag, BundleURI, BundleSHA256 string
	SizeBytes                                        int64
}

func hashFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func PackDirTarZst(src, dst string) (string, int64, error) {
	f, err := os.Create(dst)
	if err != nil {
		return "", 0, err
	}
	zw, err := zstd.NewWriter(f)
	if err != nil {
		f.Close()
		return "", 0, err
	}
	tw := tar.NewWriter(zw)
	walkErr := filepath.Walk(src, func(p string, info os.FileInfo, err error) error {
		if err != nil || p == src {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("symlink rejected in bundle: %s", p)
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		hdr, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		hdr.Name = filepath.ToSlash(rel)
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			in, err := os.Open(p)
			if err != nil {
				return err
			}
			_, copyErr := io.Copy(tw, in)
			if closeErr := in.Close(); copyErr == nil {
				copyErr = closeErr
			}
			return copyErr
		}
		return nil
	})
	closeErr := errors.Join(tw.Close(), zw.Close(), f.Close())
	if walkErr != nil {
		return "", 0, walkErr
	}
	if closeErr != nil {
		return "", 0, closeErr
	}
	return hashFile(dst)
}

func UnpackTarZst(src, dst string) error {
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	defer f.Close()
	zr, err := zstd.NewReader(f)
	if err != nil {
		return err
	}
	defer zr.Close()
	tr := tar.NewReader(zr)
	base, err := filepath.Abs(dst)
	if err != nil {
		return err
	}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		clean := filepath.ToSlash(hdr.Name)
		if filepath.IsAbs(hdr.Name) || strings.HasPrefix(clean, "/") || clean == ".." || strings.HasPrefix(clean, "../") || strings.Contains(clean, "/../") || strings.HasSuffix(clean, "/..") {
			return fmt.Errorf("invalid tar path: %s", hdr.Name)
		}
		if hdr.Typeflag == tar.TypeSymlink || hdr.Typeflag == tar.TypeLink {
			return fmt.Errorf("link rejected in tar: %s", hdr.Name)
		}
		target := filepath.Join(base, filepath.FromSlash(clean))
		if target != base && !strings.HasPrefix(target, base+string(os.PathSeparator)) {
			return fmt.Errorf("tar path escapes destination: %s", hdr.Name)
		}
		if hdr.FileInfo().IsDir() {
			if err := os.MkdirAll(target, hdr.FileInfo().Mode().Perm()); err != nil {
				return err
			}
			if os.Geteuid() == 0 && (hdr.Uid != 0 || hdr.Gid != 0) {
				if err := os.Chown(target, hdr.Uid, hdr.Gid); err != nil {
					return err
				}
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
			return err
		}
		out, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, hdr.FileInfo().Mode().Perm())
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(out, tr)
		if err := errors.Join(copyErr, out.Close()); err != nil {
			return err
		}
		if os.Geteuid() == 0 && (hdr.Uid != 0 || hdr.Gid != 0) {
			if err := os.Chown(target, hdr.Uid, hdr.Gid); err != nil {
				return err
			}
		}
	}
}

func PackBundle(cpDir, rootDir string, conv []byte, meta BundleManifest, outDir string) (BundleManifest, []byte, string, int64, error) {
	if err := os.MkdirAll(outDir, 0700); err != nil {
		return BundleManifest{}, nil, "", 0, err
	}
	meta.Format = BundleFormat
	if meta.CreatedAt.IsZero() {
		meta.CreatedAt = time.Now().UTC()
	}
	meta.Files = make(map[string]FileMeta, 3)
	var total int64
	for _, pair := range [][2]string{{"checkpoint.tar.zst", cpDir}, {"rootfs.tar.zst", rootDir}} {
		h, sz, err := PackDirTarZst(pair[1], filepath.Join(outDir, pair[0]))
		if err != nil {
			return BundleManifest{}, nil, "", 0, err
		}
		meta.Files[pair[0]] = FileMeta{SHA256: h, SizeBytes: sz}
		total += sz
	}
	if len(conv) > 0 {
		convPath := filepath.Join(outDir, "conversation.jsonl")
		if err := os.WriteFile(convPath, conv, 0600); err != nil {
			return BundleManifest{}, nil, "", 0, err
		}
		h, sz, err := hashFile(convPath)
		if err != nil {
			return BundleManifest{}, nil, "", 0, err
		}
		meta.Files["conversation.jsonl"] = FileMeta{SHA256: h, SizeBytes: sz}
		total += sz
	}
	manifestBytes, err := json.Marshal(meta)
	if err != nil {
		return BundleManifest{}, nil, "", 0, err
	}
	manifestPath := filepath.Join(outDir, "manifest.json")
	if err := os.WriteFile(manifestPath, manifestBytes, 0600); err != nil {
		return BundleManifest{}, nil, "", 0, err
	}
	bundleSHA, mSize, err := hashFile(manifestPath)
	if err != nil {
		return BundleManifest{}, nil, "", 0, err
	}
	return meta, manifestBytes, bundleSHA, total + mSize, nil
}

func VerifyAndUnpackBundle(bundleDir, expectedFP, expectedBundleSHA, dstCheckpoint, dstRootfs string) (BundleManifest, []byte, error) {
	manifestPath := filepath.Join(bundleDir, "manifest.json")
	manifestBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		return BundleManifest{}, nil, err
	}
	if expectedBundleSHA != "" {
		sum := sha256.Sum256(manifestBytes)
		if hex.EncodeToString(sum[:]) != expectedBundleSHA {
			return BundleManifest{}, nil, errors.New("bundle manifest sha256 mismatch")
		}
	}
	var m BundleManifest
	if err := json.Unmarshal(manifestBytes, &m); err != nil {
		return BundleManifest{}, nil, err
	}
	if m.Format != BundleFormat {
		return m, nil, fmt.Errorf("unsupported bundle format %q", m.Format)
	}
	if expectedFP != "" && m.RuntimeFingerprint != expectedFP {
		return m, nil, fmt.Errorf("bundle fingerprint %q != expected %q", m.RuntimeFingerprint, expectedFP)
	}
	for _, req := range []string{"checkpoint.tar.zst", "rootfs.tar.zst"} {
		if _, ok := m.Files[req]; !ok {
			return m, nil, fmt.Errorf("bundle missing required file %s", req)
		}
	}
	for name, meta := range m.Files {
		if strings.ContainsAny(name, `/\`) || name == ".." || name == "." {
			return m, nil, fmt.Errorf("invalid bundle filename %q", name)
		}
		h, sz, err := hashFile(filepath.Join(bundleDir, name))
		if err != nil {
			return m, nil, err
		}
		if h != meta.SHA256 || sz != meta.SizeBytes {
			return m, nil, fmt.Errorf("checksum mismatch for %s", name)
		}
	}
	if err := os.MkdirAll(filepath.Dir(dstCheckpoint), 0700); err != nil {
		return m, nil, err
	}
	if err := os.MkdirAll(filepath.Dir(dstRootfs), 0700); err != nil {
		return m, nil, err
	}
	tmpCP, err := os.MkdirTemp(filepath.Dir(dstCheckpoint), ".cp-unpack-")
	if err != nil {
		return m, nil, err
	}
	defer func() {
		if tmpCP != "" {
			os.RemoveAll(tmpCP)
		}
	}()
	if err := UnpackTarZst(filepath.Join(bundleDir, "checkpoint.tar.zst"), tmpCP); err != nil {
		return m, nil, err
	}
	// If dstRootfs already exists as an empty dir (e.g. pre-created btrfs subvolume),
	// unpack directly into it to preserve subvolume identity instead of renaming over it.
	useExistingRootfs := false
	if st, err := os.Stat(dstRootfs); err == nil && st.IsDir() {
		entries, readErr := os.ReadDir(dstRootfs)
		if readErr != nil {
			return m, nil, readErr
		}
		if len(entries) == 0 {
			useExistingRootfs = true
		}
	}
	var tmpRF string
	if useExistingRootfs {
		if err := UnpackTarZst(filepath.Join(bundleDir, "rootfs.tar.zst"), dstRootfs); err != nil {
			return m, nil, err
		}
	} else {
		tmpRF, err = os.MkdirTemp(filepath.Dir(dstRootfs), ".rf-unpack-")
		if err != nil {
			return m, nil, err
		}
		defer func() {
			if tmpRF != "" {
				os.RemoveAll(tmpRF)
			}
		}()
		if err := UnpackTarZst(filepath.Join(bundleDir, "rootfs.tar.zst"), tmpRF); err != nil {
			return m, nil, err
		}
	}
	if err := os.RemoveAll(dstCheckpoint); err != nil {
		return m, nil, err
	}
	if err := os.Rename(tmpCP, dstCheckpoint); err != nil {
		return m, nil, err
	}
	tmpCP = ""
	if !useExistingRootfs {
		if err := os.RemoveAll(dstRootfs); err != nil {
			return m, nil, err
		}
		if err := os.Rename(tmpRF, dstRootfs); err != nil {
			return m, nil, err
		}
		tmpRF = ""
	}
	var conv []byte
	if _, ok := m.Files["conversation.jsonl"]; ok {
		conv, err = os.ReadFile(filepath.Join(bundleDir, "conversation.jsonl"))
		if err != nil {
			return m, nil, err
		}
	}
	return m, conv, nil
}

func (s *Store) EnsureBucket(ctx context.Context) error {
	ok, err := s.client.BucketExists(ctx, s.bucket)
	if err != nil {
		return err
	}
	if !ok {
		return s.client.MakeBucket(ctx, s.bucket, minio.MakeBucketOptions{})
	}
	return nil
}

func (s *Store) UploadBundle(ctx context.Context, tenant, actor, manifestID, cpDir, rootDir string, conv []byte, meta BundleManifest) (UploadResult, error) {
	tmp, err := os.MkdirTemp("", "aegis-bundle-")
	if err != nil {
		return UploadResult{}, err
	}
	defer os.RemoveAll(tmp)
	packed, manifestBytes, bundleSHA, totalSize, err := PackBundle(cpDir, rootDir, conv, meta, tmp)
	if err != nil {
		return UploadResult{}, err
	}
	prefix := fmt.Sprintf("aegis/%s/%s/%s/bundle-v1/", tenant, actor, manifestID)
	uploadFile := func(name string) (minio.UploadInfo, error) {
		f, err := os.Open(filepath.Join(tmp, name))
		if err != nil {
			return minio.UploadInfo{}, err
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil {
			return minio.UploadInfo{}, err
		}
		return s.client.PutObject(ctx, s.bucket, prefix+name, f, st.Size(), minio.PutObjectOptions{})
	}
	for name := range packed.Files {
		if _, err := uploadFile(name); err != nil {
			return UploadResult{}, err
		}
	}
	if _, err := uploadFile("manifest.json"); err != nil {
		return UploadResult{}, err
	}
	stat, err := s.client.StatObject(ctx, s.bucket, prefix+"manifest.json", minio.StatObjectOptions{})
	if err != nil {
		return UploadResult{}, err
	}
	if stat.Size != int64(len(manifestBytes)) {
		return UploadResult{}, fmt.Errorf("uploaded manifest size %d != local %d", stat.Size, len(manifestBytes))
	}
	uri := (&url.URL{Scheme: "s3", Host: s.bucket, Path: "/" + prefix}).String()
	return UploadResult{
		Bucket:       s.bucket,
		KeyPrefix:    prefix,
		ETag:         stat.ETag,
		BundleURI:    uri,
		BundleSHA256: bundleSHA,
		SizeBytes:    totalSize,
	}, nil
}

func (s *Store) DownloadAndUnpack(ctx context.Context, bucket, prefix, expectedFP, expectedBundleSHA, dstCheckpoint, dstRootfs string) (BundleManifest, []byte, error) {
	if bucket == "" {
		bucket = s.bucket
	}
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	tmp, err := os.MkdirTemp("", "aegis-download-")
	if err != nil {
		return BundleManifest{}, nil, err
	}
	defer os.RemoveAll(tmp)
	download := func(name string) error {
		obj, err := s.client.GetObject(ctx, bucket, prefix+name, minio.GetObjectOptions{})
		if err != nil {
			return err
		}
		defer obj.Close()
		out, err := os.Create(filepath.Join(tmp, name))
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(out, obj)
		return errors.Join(copyErr, out.Close())
	}
	if err := download("manifest.json"); err != nil {
		return BundleManifest{}, nil, err
	}
	raw, err := os.ReadFile(filepath.Join(tmp, "manifest.json"))
	if err != nil {
		return BundleManifest{}, nil, err
	}
	var m BundleManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return BundleManifest{}, nil, err
	}
	for name := range m.Files {
		if strings.ContainsAny(name, `/\`) || name == ".." || name == "." {
			return m, nil, fmt.Errorf("invalid bundle filename %q", name)
		}
		if err := download(name); err != nil {
			return m, nil, err
		}
	}
	return VerifyAndUnpackBundle(tmp, expectedFP, expectedBundleSHA, dstCheckpoint, dstRootfs)
}

func (s *Store) DeletePrefix(ctx context.Context, bucket, prefix string) error {
	if bucket == "" {
		bucket = s.bucket
	}
	for obj := range s.client.ListObjects(ctx, bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if obj.Err != nil {
			resp := minio.ToErrorResponse(obj.Err)
			if resp.Code == "NoSuchBucket" || resp.Code == "NoSuchKey" {
				return nil
			}
			return obj.Err
		}
		if err := s.client.RemoveObject(ctx, bucket, obj.Key, minio.RemoveObjectOptions{}); err != nil {
			resp := minio.ToErrorResponse(err)
			if resp.Code != "NoSuchKey" && resp.Code != "NoSuchBucket" {
				return err
			}
		}
	}
	return nil
}
