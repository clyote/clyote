use super::{server_end_point, signature_algorithm};
use rustls_pki_types::CertificateDer;
use rustls_pki_types::pem::PemObject;
use sha2::{Digest, Sha256};

// Self-signed certificates of `orders.example`, made with `openssl req -x509` for these tests; their
// keys were not kept.
const RSA_SHA256: &str = include_str!("tls/rsa-sha256.pem");
const ECDSA_SHA384: &str = include_str!("tls/ecdsa-sha384.pem");
const ECDSA_SHA512: &str = include_str!("tls/ecdsa-sha512.pem");
const ED25519: &str = include_str!("tls/ed25519.pem");
const RSA_PSS: &str = include_str!("tls/rsa-pss.pem");

fn der(pem: &str) -> Vec<u8> {
    CertificateDer::from_pem_slice(pem.as_bytes())
        .unwrap()
        .as_ref()
        .to_vec()
}

#[test]
fn reads_the_signature_algorithm_of_a_certificate() {
    // sha256WithRSAEncryption, ecdsa-with-SHA384 and id-Ed25519.
    for (pem, oid) in [
        (RSA_SHA256, "2a864886f70d01010b"),
        (ECDSA_SHA384, "2a8648ce3d040303"),
        (ED25519, "2b6570"),
    ] {
        assert_eq!(
            signature_algorithm(&der(pem)).map(hex::encode).as_deref(),
            Some(oid)
        );
    }
}

#[test]
fn binds_the_hash_of_the_certificate_by_the_hash_of_its_signature() {
    // The expected values are those of `openssl dgst` over the DER of each certificate.
    for (pem, digest) in [
        (
            RSA_SHA256,
            "f285e87b17a1594307bfcb10d51896674cb4fa517e16d6ccadea45083292f711",
        ),
        (
            ECDSA_SHA384,
            "7681878583f2774a9340f1bdaae2029b02b84ede0a6b0ff6cb32eda6d6387ae8d9c0ad16860bf5aa6b76ec74c6c3329e",
        ),
        (
            ECDSA_SHA512,
            "58f74162a18abf5eee4886ea71573c1bd522acdc35078483695d18c57f65829c2898a59effd0ce3c7729bbe93d38b76997f4703fb2ad20c7a8f11c3e0ce8d07b",
        ),
    ] {
        assert_eq!(
            server_end_point(&der(pem)).map(hex::encode).as_deref(),
            Some(digest)
        );
    }
}

#[test]
fn an_algorithm_without_one_hash_in_its_identifier_binds_nothing() {
    for pem in [ED25519, RSA_PSS] {
        assert_eq!(server_end_point(&der(pem)), None);
    }
}

#[test]
fn md5_and_sha1_signatures_bind_with_sha256() {
    let certificate = der(RSA_SHA256);
    let oid = hex::decode("2a864886f70d01010b").unwrap();
    // The last of the two places that name the algorithm is `signatureAlgorithm`.
    let last_arc = certificate
        .windows(oid.len())
        .rposition(|window| window == oid)
        .unwrap()
        + oid.len()
        - 1;
    for arc in [4, 5] {
        let mut certificate = certificate.clone();
        certificate[last_arc] = arc;
        assert_eq!(
            server_end_point(&certificate),
            Some(Sha256::digest(&certificate).to_vec())
        );
    }
}

#[test]
fn a_certificate_cut_anywhere_binds_nothing() {
    for pem in [RSA_SHA256, ECDSA_SHA384, ED25519] {
        let certificate = der(pem);
        for length in 0..certificate.len() {
            assert_eq!(
                signature_algorithm(&certificate[..length]),
                None,
                "{length}"
            );
        }
    }
}

#[test]
fn lengths_that_lie_bind_nothing() {
    // The smallest input that reads: an empty tbsCertificate and the OID of Ed25519.
    let smallest = hex::decode("30093000300506032b6570").unwrap();
    assert_eq!(
        signature_algorithm(&smallest),
        Some([0x2b, 0x65, 0x70].as_slice())
    );
    for (lie, input) in [
        (
            "certificate longer than the input",
            "300a300030050603 2b6570",
        ),
        (
            "certificate shorter than the input",
            "3008300030050603 2b6570",
        ),
        ("tbsCertificate past the end", "3009307f30050603 2b6570"),
        ("algorithm past the end", "3009300030060603 2b6570"),
        ("OID past the end", "3009300030050604 2b6570"),
        ("indefinite length", "3080300030050603 2b6570 0000"),
        ("length of five bytes", "30850000000009 300030050603 2b6570"),
        (
            "length not in the fewest bytes",
            "308109 300030050603 2b6570",
        ),
        ("length with a leading zero", "30820009 300030050603 2b6570"),
        ("huge length", "3084ffffffff 300030050603 2b6570"),
        ("length cut short", "308201"),
        ("another tag", "3109300030050603 2b6570"),
    ] {
        let input = hex::decode(input.replace(' ', "")).unwrap();
        assert_eq!(signature_algorithm(&input), None, "{lie}");
    }
}
