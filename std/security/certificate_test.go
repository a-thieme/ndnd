package security_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/x509"
	"encoding/base64"
	"testing"
	"time"

	enc "github.com/named-data/ndnd/std/encoding"
	"github.com/named-data/ndnd/std/ndn"
	"github.com/named-data/ndnd/std/ndn/spec_2022"
	sec "github.com/named-data/ndnd/std/security"
	"github.com/named-data/ndnd/std/security/signer"
	tu "github.com/named-data/ndnd/std/utils/testutils"
	"github.com/stretchr/testify/require"
)

// (AI GENERATED DESCRIPTION): Tests that the `SignCert` function correctly returns an error when invoked with a nil signer and nil data.
func TestSignCertInvalid(t *testing.T) {
	tu.SetT(t)

	_, err := sec.SignCert(sec.SignCertArgs{
		Signer:   nil,
		Data:     nil,
		IssuerId: ISSUER,
	})
	require.Error(t, err)
}

// (AI GENERATED DESCRIPTION): Verifies that a key can self‑sign its own certificate, checking the certificate name, public‑key content, validity period, and Ed25519 signature correctness.
func TestSignCertSelf(t *testing.T) {
	tu.SetT(t)

	aliceKey, _ := base64.StdEncoding.DecodeString(KEY_ALICE)
	aliceKeyData, _, _ := spec_2022.Spec{}.ReadData(enc.NewBufferView(aliceKey))
	aliceSigner := tu.NoErr(signer.UnmarshalSecret(aliceKeyData))

	// self-sign alice's key
	aliceCert, err := sec.SignCert(sec.SignCertArgs{
		Signer:    aliceSigner,
		Data:      aliceKeyData,
		IssuerId:  ISSUER,
		NotBefore: T1,
		NotAfter:  T2,
	})
	require.NoError(t, err)
	cert, certSigCov, err := spec_2022.Spec{}.ReadData(enc.NewWireView(aliceCert))
	require.NoError(t, err)

	// check certificate name
	name := cert.Name()
	require.True(t, KEY_ALICE_NAME.IsPrefix(name))
	require.Equal(t, len(KEY_ALICE_NAME)+2, len(name))
	require.True(t, name.At(-1).IsVersion())
	require.Greater(t, name.At(-1).NumberVal(), uint64(0))
	require.Equal(t, ISSUER, name.At(-2))

	// check data content is public key
	require.Equal(t, ndn.ContentTypeKey, cert.ContentType().Unwrap())
	alicePub := tu.NoErr(aliceSigner.Public())
	require.Equal(t, alicePub, cert.Content().Join())

	// check signature format
	signature := cert.Signature()
	require.Equal(t, ndn.SignatureEd25519, signature.SigType())
	require.Equal(t, aliceSigner.KeyName(), signature.KeyName())

	// check validity period
	notBefore, notAfter := signature.Validity()
	require.Equal(t, T1, notBefore.Unwrap())
	require.Equal(t, T2, notAfter.Unwrap())

	// check signature
	require.Equal(t, 64, len(signature.SigValue())) // ed25519
	require.True(t, tu.NoErr(signer.ValidateData(cert, certSigCov, cert)))
}

// (AI GENERATED DESCRIPTION): Verifies that Alice’s signer can correctly sign a root certificate, producing a certificate with the expected name, content, signature format, validity period, and that the signature verifies against Alice’s own certificate.
func TestSignCertOther(t *testing.T) {
	tu.SetT(t)

	aliceKey, _ := base64.StdEncoding.DecodeString(KEY_ALICE)
	aliceKeyData, _, _ := spec_2022.Spec{}.ReadData(enc.NewBufferView(aliceKey))
	aliceSigner := tu.NoErr(signer.UnmarshalSecret(aliceKeyData))

	// self signed alice's key
	aliceCertWire, err := sec.SignCert(sec.SignCertArgs{
		Signer:    aliceSigner,
		Data:      aliceKeyData,
		IssuerId:  ISSUER,
		NotBefore: T1,
		NotAfter:  T2,
	})
	require.NoError(t, err)
	aliceCertData, _, err := spec_2022.Spec{}.ReadData(enc.NewWireView(aliceCertWire))
	require.NoError(t, err)

	// parse existing certificate
	rootCert, _ := base64.StdEncoding.DecodeString(CERT_ROOT)
	rootCertData, _, _ := spec_2022.Spec{}.ReadData(enc.NewBufferView(rootCert))

	// sign root cert with alice's key
	newCertB, err := sec.SignCert(sec.SignCertArgs{
		Signer:    aliceSigner,
		Data:      rootCertData,
		IssuerId:  ISSUER,
		NotBefore: T1,
		NotAfter:  T2,
	})
	require.NoError(t, err)
	newCert, newSigCov, err := spec_2022.Spec{}.ReadData(enc.NewWireView(newCertB))
	require.NoError(t, err)

	// check certificate name
	name := newCert.Name()
	require.True(t, KEY_ROOT_NAME.IsPrefix(name))
	require.Equal(t, len(KEY_ROOT_NAME)+2, len(name))
	require.True(t, name.At(-1).IsVersion())
	require.Greater(t, name.At(-1).NumberVal(), uint64(0))
	require.Equal(t, ISSUER, name.At(-2))

	// check data content is public key
	require.Equal(t, ndn.ContentTypeKey, newCert.ContentType().Unwrap())
	rootPub := rootCertData.Content().Join()
	require.Equal(t, rootPub, newCert.Content().Join())

	// check signature format
	signature := newCert.Signature()
	require.Equal(t, ndn.SignatureEd25519, signature.SigType())
	require.Equal(t, aliceSigner.KeyName(), signature.KeyName())

	// check validity period
	notBefore, notAfter := signature.Validity()
	require.Equal(t, T1, notBefore.Unwrap())
	require.Equal(t, T2, notAfter.Unwrap())

	// check signature
	require.Equal(t, 64, len(signature.SigValue())) // ed25519
	require.True(t, tu.NoErr(signer.ValidateData(newCert, newSigCov, aliceCertData)))
}

func TestSignCertWithSignerCertName(t *testing.T) {
	tu.SetT(t)

	aliceKey, _ := base64.StdEncoding.DecodeString(KEY_ALICE)
	aliceKeyData, _, _ := spec_2022.Spec{}.ReadData(enc.NewBufferView(aliceKey))
	aliceSigner := tu.NoErr(signer.UnmarshalSecret(aliceKeyData))

	// self signed alice's key to obtain a certificate name for the KeyLocator
	aliceCertWire := tu.NoErr(sec.SignCert(sec.SignCertArgs{
		Signer:    aliceSigner,
		Data:      aliceKeyData,
		IssuerId:  ISSUER,
		NotBefore: T1,
		NotAfter:  T2,
	}))
	aliceCertData, _, _ := spec_2022.Spec{}.ReadData(enc.NewWireView(aliceCertWire))

	// parse existing certificate
	rootCert, _ := base64.StdEncoding.DecodeString(CERT_ROOT)
	rootCertData, _, _ := spec_2022.Spec{}.ReadData(enc.NewBufferView(rootCert))

	// sign root cert with alice's key but force the KeyLocator to use alice's cert name
	newCertB := tu.NoErr(sec.SignCert(sec.SignCertArgs{
		Signer:    aliceSigner,
		Data:      rootCertData,
		IssuerId:  ISSUER,
		NotBefore: T1,
		NotAfter:  T2,
	}))
	newCert, newSigCov, err := spec_2022.Spec{}.ReadData(enc.NewWireView(newCertB))
	require.NoError(t, err)

	signature := newCert.Signature()
	require.Equal(t, aliceSigner.KeyName(), signature.KeyName())
	require.True(t, tu.NoErr(signer.ValidateData(newCert, newSigCov, aliceCertData)))
}

func TestEncodeDecodeCertList(t *testing.T) {
	tu.SetT(t)
	n1 := tu.NoErr(enc.NameFromStr("/ndn/alice/KEY/aa/self/v=1"))
	n2 := tu.NoErr(enc.NameFromStr("/ndn/alice/KEY/bb/ndn/v=2"))

	wire, err := sec.EncodeCertList([]enc.Name{n1, n2})
	require.NoError(t, err)
	decoded, err := sec.DecodeCertList(wire)
	require.NoError(t, err)
	require.Equal(t, []enc.Name{n1, n2}, decoded)

	_, err = sec.EncodeCertList(nil)
	require.Error(t, err)

	_, err = sec.DecodeCertList(enc.Wire{[]byte{0x01, 0x02}})
	require.Error(t, err)
}

func TestAppendCertList(t *testing.T) {
	tu.SetT(t)
	n1 := tu.NoErr(enc.NameFromStr("/ndn/alice/KEY/aa/self/v=1"))
	n2 := tu.NoErr(enc.NameFromStr("/ndn/alice/KEY/bb/ndn/v=2"))

	wire, err := sec.EncodeCertList([]enc.Name{n1})
	require.NoError(t, err)
	decoded, err := sec.DecodeCertList(wire)
	require.NoError(t, err)
	require.Equal(t, []enc.Name{n1}, decoded)

	wire2, err2 := sec.AppendCertList(wire, []enc.Name{n2})
	require.NoError(t, err2)

	decoded, err = sec.DecodeCertList(wire2)
	require.NoError(t, err)
	require.Equal(t, []enc.Name{n1, n2}, decoded)
}

// readTLV reads one TLV (single- or multi-octet type/length) from b.
func readTLV(t *testing.T, b []byte) (typ uint64, val []byte, rest []byte) {
	num := func() uint64 {
		require.NotEmpty(t, b)
		first := b[0]
		b = b[1:]
		if first < 253 {
			return uint64(first)
		}
		n := map[byte]int{253: 2, 254: 4, 255: 8}[first]
		require.GreaterOrEqual(t, len(b), n)
		var v uint64
		for _, c := range b[:n] {
			v = v<<8 | uint64(c)
		}
		b = b[n:]
		return v
	}
	typ = num()
	l := num()
	require.GreaterOrEqual(t, uint64(len(b)), l)
	return typ, b[:l], b[l:]
}

// signedP384Cert makes a throwaway self-signed P-384 certificate.
func signedP384Cert(t *testing.T, desc map[string]string) (wire []byte, sk ndn.Signer, start, end time.Time) {
	name := tu.NoErr(enc.NameFromStr("/throwaway/root"))
	sk = tu.NoErr(signer.KeygenEcc(sec.MakeKeyName(name), elliptic.P384()))
	start = time.Now().Add(-time.Minute)
	end = start.AddDate(1, 0, 0)
	w, err := sec.SelfSign(sec.SignCertArgs{
		Signer:      sk,
		IssuerId:    ISSUER,
		NotBefore:   start,
		NotAfter:    end,
		Description: desc,
	})
	require.NoError(t, err)
	return w.Join(), sk, start, end
}

// sigInfoChildTypes returns the child TLV types of SignatureInfo in wire order.
func sigInfoChildTypes(t *testing.T, wire []byte) (types []uint64) {
	typ, body, _ := readTLV(t, wire)
	require.Equal(t, uint64(0x06), typ)
	for len(body) > 0 {
		var v []byte
		typ, v, body = readTLV(t, body)
		if typ == 0x16 {
			for len(v) > 0 {
				var ct uint64
				ct, _, v = readTLV(t, v)
				types = append(types, ct)
			}
			return types
		}
	}
	t.Fatal("no SignatureInfo")
	return nil
}

func TestSelfSignP384Description(t *testing.T) {
	tu.SetT(t)
	before := time.Now().UnixMilli()
	wire, _, start, end := signedP384Cert(t, map[string]string{"Org": "Example Testbed Root"})
	after := time.Now().UnixMilli()

	// Exact SignatureInfo child order: type, KeyLocator, SignatureTime,
	// ValidityPeriod, AdditionalDescription
	require.Equal(t, []uint64{27, 28, 40, 253, 258}, sigInfoChildTypes(t, wire))

	cert, covered, err := spec_2022.Spec{}.ReadData(enc.NewBufferView(wire))
	require.NoError(t, err)

	// Millisecond signing time within the generation window
	sigTime := cert.(*spec_2022.Data).SigTime()
	require.NotNil(t, sigTime)
	require.GreaterOrEqual(t, sigTime.UnixMilli(), before)
	require.LessOrEqual(t, sigTime.UnixMilli(), after)
	raw := cert.(*spec_2022.Data).SignatureInfo.SignatureTime.Unwrap()
	require.Equal(t, time.Duration(0), raw%time.Millisecond)

	// Validity
	nb, na := cert.Signature().Validity()
	require.Equal(t, start.UTC().Truncate(time.Second), nb.Unwrap())
	require.Equal(t, end.UTC().Truncate(time.Second), na.Unwrap())

	// Description
	desc := cert.(*spec_2022.Data).SignatureInfo.AdditionalDescription
	require.NotNil(t, desc)
	require.Len(t, desc.DescriptionEntries, 1)
	require.Equal(t, "Org", desc.DescriptionEntries[0].DescriptionKey)
	require.Equal(t, "Example Testbed Root", desc.DescriptionEntries[0].DescriptionValue)

	// P-384 SPKI
	pk, err := x509.ParsePKIXPublicKey(cert.Content().Join())
	require.NoError(t, err)
	ec, ok := pk.(*ecdsa.PublicKey)
	require.True(t, ok)
	require.Equal(t, elliptic.P384(), ec.Curve)

	// Self-signature verifies
	require.Equal(t, ndn.SignatureSha256WithEcdsa, cert.Signature().SigType())
	ok, err = signer.ValidateData(cert, covered, cert)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestSelfSignNoDescription(t *testing.T) {
	tu.SetT(t)
	for _, desc := range []map[string]string{nil, {}} {
		wire, _, _, _ := signedP384Cert(t, desc)
		require.Equal(t, []uint64{27, 28, 40, 253}, sigInfoChildTypes(t, wire))
		cert, _, err := spec_2022.Spec{}.ReadData(enc.NewBufferView(wire))
		require.NoError(t, err)
		require.Nil(t, cert.(*spec_2022.Data).SignatureInfo.AdditionalDescription)
	}
}

func TestSignCertDescriptionDeterministicOrder(t *testing.T) {
	tu.SetT(t)
	wire, _, _, _ := signedP384Cert(t, map[string]string{"b": "2", "c": "3", "a": "1"})
	cert, _, err := spec_2022.Spec{}.ReadData(enc.NewBufferView(wire))
	require.NoError(t, err)
	var keys []string
	for _, e := range cert.(*spec_2022.Data).SignatureInfo.AdditionalDescription.DescriptionEntries {
		keys = append(keys, e.DescriptionKey)
	}
	require.Equal(t, []string{"a", "b", "c"}, keys)
}
