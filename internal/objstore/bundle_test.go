package objstore

import (
	"archive/tar"
	"os"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestBundlePackVerifyTamperAndTraversal(t *testing.T) {
	tmp := t.TempDir()
	cpSrc := filepath.Join(tmp, "cp-src")
	rfSrc := filepath.Join(tmp, "rf-src")
	bundleDir := filepath.Join(tmp, "bundle")
	if err := os.MkdirAll(cpSrc, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(rfSrc, "sub"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cpSrc, "pages.img"), []byte("checkpoint-bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rfSrc, "sub", "nonce.txt"), []byte("nonce-42"), 0600); err != nil {
		t.Fatal(err)
	}
	conv := []byte("{\"step\":1}\n")
	meta := BundleManifest{TenantID: "t1", ActorUID: "a1", ManifestID: "m1", RuntimeFingerprint: "runsc-v1", Epoch: 2}

	_, _, bundleSHA, total, err := PackBundle(cpSrc, rfSrc, conv, meta, bundleDir)
	if err != nil || len(bundleSHA) != 64 || total <= 0 {
		t.Fatalf("pack failed: sha=%q total=%d err=%v", bundleSHA, total, err)
	}

	cpDst := filepath.Join(tmp, "cp-dst")
	rfDst := filepath.Join(tmp, "rf-dst")
	// Pre-create empty rootfs dir (simulating btrfs subvolume) and verify unpack preserves its inode.
	if err := os.MkdirAll(rfDst, 0700); err != nil {
		t.Fatal(err)
	}
	beforeInfo, err := os.Stat(rfDst)
	if err != nil {
		t.Fatal(err)
	}
	gotMeta, gotConv, err := VerifyAndUnpackBundle(bundleDir, "runsc-v1", bundleSHA, cpDst, rfDst)
	if err != nil {
		t.Fatalf("unpack failed: %v", err)
	}
	afterInfo, err := os.Stat(rfDst)
	if err != nil || !os.SameFile(beforeInfo, afterInfo) {
		t.Fatalf("expected pre-created rootfs dir/subvolume identity to be preserved")
	}
	if gotMeta.Format != BundleFormat || string(gotConv) != string(conv) {
		t.Fatalf("unexpected manifest/conv: %+v %q", gotMeta, gotConv)
	}
	got, err := os.ReadFile(filepath.Join(rfDst, "sub", "nonce.txt"))
	if err != nil || string(got) != "nonce-42" {
		t.Fatalf("restored file mismatch: %q %v", got, err)
	}

	// Fingerprint mismatch rejected.
	if _, _, err := VerifyAndUnpackBundle(bundleDir, "runsc-v2", bundleSHA, filepath.Join(tmp, "cp-fp"), filepath.Join(tmp, "rf-fp")); err == nil {
		t.Fatal("expected fingerprint mismatch rejection")
	}

	// 1-byte flip in checkpoint.tar.zst rejected.
	cpArchive := filepath.Join(bundleDir, "checkpoint.tar.zst")
	raw, err := os.ReadFile(cpArchive)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(cpArchive, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := VerifyAndUnpackBundle(bundleDir, "runsc-v1", bundleSHA, filepath.Join(tmp, "cp-bad"), filepath.Join(tmp, "rf-bad")); err == nil {
		t.Fatal("expected tampered checkpoint.tar.zst rejection")
	}

	// Tar path traversal rejected.
	evilArchive := filepath.Join(tmp, "evil.tar.zst")
	f, err := os.Create(evilArchive)
	if err != nil {
		t.Fatal(err)
	}
	zw, _ := zstd.NewWriter(f)
	tw := tar.NewWriter(zw)
	_ = tw.WriteHeader(&tar.Header{Name: "../escape.txt", Mode: 0600, Size: 4})
	_, _ = tw.Write([]byte("evil"))
	_ = tw.Close()
	_ = zw.Close()
	_ = f.Close()
	if err := UnpackTarZst(evilArchive, filepath.Join(tmp, "safe-dst")); err == nil {
		t.Fatal("expected tar traversal rejection")
	}
}
