package testestate

import (
	"bytes"
	"crypto/aes"
	"encoding/binary"
	"fmt"
	"os"
	"strings"
)

// LoginFileKey is the key WriteLoginFile writes into every file: 20 bytes, as mysql_config_editor writes a
// random one. A test that builds a damaged record encrypts it with LoginFileBlock.
var LoginFileKey = [20]byte{'g', 'o', 'a', 'r', 'c', 'h', 'i', 'v', 'e', '-', 'l', 'g', 'p', '1', '-', 't', 'e', 's', 't', '!'}

// WriteLoginFile writes plaintext as a MySQL login file at path, mode 0600 (LGP-1, spec §2.1), in the format
// mysql_config_editor writes: four unused bytes, the 20-byte key, then each line of plaintext, its line end
// included, as one record: a little-endian 32-bit length, then that many bytes of AES-128-ECB ciphertext with
// PKCS#7 padding, under the key folded to 16 bytes by XOR. So a test can build a file for any parsing rule, and
// MySQL's own my_print_defaults reads it as it reads the editor's.
func WriteLoginFile(path, plaintext string) error {
	out := make([]byte, 4, 4+len(LoginFileKey))
	out = append(out, LoginFileKey[:]...)
	for _, line := range strings.SplitAfter(plaintext, "\n") {
		if line == "" {
			continue
		}
		out = AppendLoginRecord(out, LoginFileBlock(Pad([]byte(line))))
	}
	if err := os.WriteFile(path, out, 0o600); err != nil {
		return err
	}
	// WriteFile's mode is cut by the umask; a login file must be exactly 0600.
	if err := os.Chmod(path, 0o600); err != nil {
		return fmt.Errorf("testestate: chmod %s: %w", path, err)
	}
	return nil
}

// Pad is plaintext with PKCS#7 padding to AES's 16-byte block: 1 to 16 bytes, each holding their count.
func Pad(plaintext []byte) []byte {
	n := aes.BlockSize - len(plaintext)%aes.BlockSize
	return append(append([]byte{}, plaintext...), bytes.Repeat([]byte{byte(n)}, n)...)
}

// LoginFileBlock is data, a whole number of AES blocks, encrypted block by block (ECB) under LoginFileKey folded
// to 16 bytes, as MySQL folds it. It adds no padding: a test passes Pad's output, or bytes whose padding is wrong.
func LoginFileBlock(data []byte) []byte {
	var key [aes.BlockSize]byte
	for i, b := range LoginFileKey {
		key[i%aes.BlockSize] ^= b
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		panic(err) // a 16-byte key is always valid
	}
	if len(data)%aes.BlockSize != 0 {
		panic(fmt.Sprintf("testestate: %d bytes are not whole AES blocks", len(data)))
	}
	out := make([]byte, len(data))
	for i := 0; i < len(data); i += aes.BlockSize {
		block.Encrypt(out[i:i+aes.BlockSize], data[i:i+aes.BlockSize])
	}
	return out
}

// AppendLoginRecord appends one record to a login file's bytes: cipher's length as a little-endian 32-bit
// integer, then cipher.
func AppendLoginRecord(file, cipher []byte) []byte {
	return append(binary.LittleEndian.AppendUint32(file, uint32(len(cipher))), cipher...)
}
