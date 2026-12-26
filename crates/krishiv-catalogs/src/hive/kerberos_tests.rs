// SPDX-License-Identifier: Apache-2.0
//! The login against a KDC and a service written here from RFC 4120 and RFC 4121. They share the message types and
//! the ciphers with the client, so the run against MIT's KDC and a real metastore stays the proof of those.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "a failed step is the test's failure"
)]

use std::cell::{Cell, RefCell};

use picky_krb::data_types::{EncApRepPartInner, LastReqInner, TicketInner};
use picky_krb::messages::ApRepInner;

use super::*;

const CLIENT: &str = "client@EXAMPLE.TEST";
const SERVICE: &str = "hive/hms.example.test@EXAMPLE.TEST";

fn principal(s: &str) -> Principal {
    Principal::parse(s).unwrap()
}

fn key(byte: u8) -> Key {
    Key::new(18, vec![byte; 32]).unwrap()
}

/// What a test's KDC does wrong.
#[derive(Default)]
struct Faults {
    nonce: Cell<u32>,
    service: RefCell<Option<Principal>>,
    client: RefCell<Option<Principal>>,
    error: Cell<Option<u8>>,
    ends: Cell<u16>,
}

fn error_message(code: u8) -> Vec<u8> {
    // The client's microseconds (a4 is the server's time) stand before the code, as a real KDC may send them.
    let mut fields = vec![
        0xa0, 3, 2, 1, 5, 0xa1, 3, 2, 1, 30, 0xa3, 4, 2, 2, 0x12, 0x34,
    ];
    fields.extend([0xa6, 3, 2, 1, code]);
    let mut sequence = vec![0x30, u8::try_from(fields.len()).unwrap()];
    sequence.extend(fields);
    let mut out = vec![KRB_ERROR, u8::try_from(sequence.len()).unwrap()];
    out.extend(sequence);
    out
}

fn time(year: u16) -> KerberosTime {
    GeneralizedTimeAsn1::from(GeneralizedTime::new(year, 1, 1, 0, 0, 0).unwrap())
}

/// The session keys: 2 for the ticket of the KDC, 3 for the service's.
fn kdc(faults: &Faults, request: &[u8]) -> Vec<u8> {
    if let Some(code) = faults.error.get() {
        return error_message(code);
    }
    let first = request.first() == Some(&0x6a);
    let req = if first {
        decode::<AsReq>(request).unwrap().0
    } else {
        decode::<TgsReq>(request).unwrap().0
    };
    let body = req.req_body.0;
    let data = req.padata.0.unwrap().0.0.remove(0).padata_data.0.0;
    let (reply_key, usage, session) = if first {
        let stamp: EncryptedData = decode(&data).unwrap();
        let stamp: PaEncTsEnc = decode(&open(&key(1), 1, &stamp).unwrap()).unwrap();
        assert!(stamp.patimestamp.0.0 > time(2025).0);
        assert!(principal(CLIENT).is(&body.cname.0.as_ref().unwrap().0, &body.realm.0));
        (key(1), 3, key(2))
    } else {
        let proof = decode::<ApReq>(&data).unwrap().0;
        let inside = open(&key(2), 7, &proof.authenticator.0).unwrap();
        let inside = decode::<Authenticator>(&inside).unwrap().0;
        let sum = key(2).checksum(6, &encode(&body).unwrap()).unwrap().1;
        assert_eq!(inside.cksum.0.unwrap().0.checksum.0.0, sum);
        (key(2), 8, key(3))
    };
    let sname = body.sname.0.unwrap().0;
    let named = faults
        .service
        .borrow()
        .as_ref()
        .map_or_else(|| sname.clone(), |p| p.encode(2).unwrap());
    let part = EncKdcRepPart {
        key: ExplicitContextTag0::from(EncryptionKey {
            key_type: ExplicitContextTag0::from(integer(18)),
            key_value: ExplicitContextTag1::from(OctetStringAsn1(session.bytes().to_vec())),
        }),
        last_req: ExplicitContextTag1::from(Asn1SequenceOf::from(vec![LastReqInner {
            lr_type: ExplicitContextTag0::from(integer(0)),
            lr_value: ExplicitContextTag1::from(time(2026)),
        }])),
        nonce: ExplicitContextTag2::from(integer(
            number(&body.nonce.0).unwrap() ^ faults.nonce.get(),
        )),
        key_expiration: Optional::from(None),
        flags: ExplicitContextTag4::from(flags(0)),
        auth_time: ExplicitContextTag5::from(time(2026)),
        start_time: Optional::from(None),
        end_time: ExplicitContextTag7::from(time(2099 - faults.ends.get())),
        renew_till: Optional::from(None),
        srealm: picky_asn1::wrapper::ExplicitContextTag9::from(body.realm.0.clone()),
        sname: picky_asn1::wrapper::ExplicitContextTag10::from(named),
        caddr: Optional::from(None),
        encrypted_pa_data: Optional::from(None),
    };
    let plain = if first {
        encode(&EncAsRepPart::from(part)).unwrap()
    } else {
        encode(&EncTgsRepPart::from(part)).unwrap()
    };
    let client = faults
        .client
        .borrow()
        .clone()
        .unwrap_or_else(|| principal(CLIENT));
    let rep = KdcRep {
        pvno: ExplicitContextTag0::from(integer(5)),
        msg_type: ExplicitContextTag1::from(integer(if first { 11 } else { 13 })),
        padata: Optional::from(None),
        crealm: ExplicitContextTag3::from(text(&client.realm).unwrap()),
        cname: ExplicitContextTag4::from(client.encode(1).unwrap()),
        ticket: ExplicitContextTag5::from(Ticket::from(TicketInner {
            tkt_vno: ExplicitContextTag0::from(integer(5)),
            realm: ExplicitContextTag1::from(body.realm.0),
            sname: ExplicitContextTag2::from(sname),
            enc_part: ExplicitContextTag3::from(sealed(&key(9), 2, b"ticket").unwrap()),
        })),
        enc_part: ExplicitContextTag6::from(sealed(&reply_key, usage, &plain).unwrap()),
    };
    if first {
        encode(&AsRep::from(rep)).unwrap()
    } else {
        encode(&TgsRep::from(rep)).unwrap()
    }
}

fn log_in_with(faults: &Faults) -> io::Result<Credential> {
    log_in(&principal(CLIENT), &key(1), &principal(SERVICE), &|m| {
        Ok(kdc(faults, m))
    })
}

fn refusal(result: io::Result<Credential>) -> String {
    match result {
        Ok(_) => panic!("the login must fail"),
        Err(e) => e.to_string(),
    }
}

/// The service's side of [`Context`]: its answer to the first token, and its channel and first number.
fn accept(first: &[u8], theirs: Option<&Key>, late: bool) -> (Vec<u8>, Channel, u64) {
    let (id, body) = token_body(first).unwrap();
    assert_eq!(id, [1, 0]);
    let request = decode::<ApReq>(body).unwrap().0;
    assert_eq!(request.ap_options.0, flags(1 << 29));
    let inside = open(&key(3), 11, &request.authenticator.0).unwrap();
    let inside = decode::<Authenticator>(&inside).unwrap().0;
    let sum = inside.cksum.0.unwrap().0;
    assert_eq!(number(&sum.cksumtype.0), Some(0x8003));
    let mut binding = vec![0; 24];
    binding.splice(0..1, [16]);
    binding.splice(20..21, [62]);
    assert_eq!(sum.checksum.0.0, binding);
    let ours = inside.subkey.0.unwrap().0;
    let ours = Key::new(number(&ours.key_type.0).unwrap(), ours.key_value.0.0).unwrap();
    let micros = number(&inside.cusec.0).unwrap();
    let part = EncApRepPart::from(EncApRepPartInner {
        ctime: ExplicitContextTag0::from(inside.ctime.0),
        cusec: ExplicitContextTag1::from(integer(if late { micros ^ 1 } else { micros })),
        subkey: Optional::from(theirs.map(|k| {
            ExplicitContextTag2::from(EncryptionKey {
                key_type: ExplicitContextTag0::from(integer(k.kind())),
                key_value: ExplicitContextTag1::from(OctetStringAsn1(k.bytes().to_vec())),
            })
        })),
        seq_number: Optional::from(Some(ExplicitContextTag3::from(integer(77)))),
    });
    let answer = encode(&ApRep::from(ApRepInner {
        pvno: ExplicitContextTag0::from(integer(5)),
        msg_type: ExplicitContextTag1::from(integer(15)),
        enc_part: ExplicitContextTag2::from(sealed(&key(3), 12, &encode(&part).unwrap()).unwrap()),
    }))
    .unwrap();
    let channel = Channel {
        key: theirs.cloned().unwrap_or(ours),
        acceptor_key: theirs.is_some(),
    };
    let sequence = number(&inside.seq_number.0.unwrap().0).unwrap();
    (token([2, 0], &answer).unwrap(), channel, sequence.into())
}

#[test]
fn a_login_opens_a_context_with_and_without_a_key_of_the_service() {
    for theirs in [None, Some(key(5))] {
        let credential = Arc::new(log_in_with(&Faults::default()).unwrap());
        let mut context = Context::new(credential);
        let first = context.step(None).unwrap();
        assert!(!context.is_established());
        assert!(context.wrap(b"early", true).is_err());
        let (answer, channel, sequence) = accept(&first, theirs.as_ref(), false);
        assert!(context.step(Some(&answer)).unwrap().is_empty());
        assert!(context.is_established());
        for i in 0..3 {
            let sent = context.wrap(b"call", i == 1).unwrap();
            let got = channel
                .unwrap(Side::Initiator, sequence + i, &sent)
                .unwrap();
            assert_eq!((got.data.as_slice(), got.sealed), (&b"call"[..], i == 1));
            let reply = channel
                .wrap(Side::Acceptor, 77 + i, b"reply", true)
                .unwrap();
            assert_eq!(context.unwrap(&reply).unwrap().data, b"reply");
            assert!(context.unwrap(&reply).is_err(), "a repeated message");
        }
    }
}

#[test]
fn a_service_that_cannot_read_the_ticket_is_refused() {
    let credential = Arc::new(log_in_with(&Faults::default()).unwrap());
    let mut context = Context::new(Arc::clone(&credential));
    let first = context.step(None).unwrap();
    let (answer, ..) = accept(&first, None, true);
    let e = context.step(Some(&answer)).unwrap_err();
    assert_eq!(e.to_string(), "the service did not prove who it is");
    // The context stays closed, also for the right answer.
    let (answer, ..) = accept(&first, None, false);
    assert!(context.step(Some(&answer)).is_err());
    assert!(!context.is_established());

    // The answer to another login does not fit this one.
    let mut other = Context::new(Arc::clone(&credential));
    other.step(None).unwrap();
    assert!(other.step(Some(&answer)).is_err());

    let mut context = Context::new(credential);
    context.step(None).unwrap();
    let e = context
        .step(Some(&token([3, 0], &error_message(37)).unwrap()))
        .unwrap_err();
    assert!(e.to_string().ends_with("the clocks differ too much"), "{e}");
}

#[test]
fn an_answer_of_the_kdc_must_fit_the_request() {
    let not_ours = "the KDC's answer is not for this request";
    let faults = Faults::default();
    faults.nonce.set(1);
    assert_eq!(refusal(log_in_with(&faults)), not_ours);

    let faults = Faults::default();
    faults
        .service
        .replace(Some(principal("hive/evil@EXAMPLE.TEST")));
    assert_eq!(refusal(log_in_with(&faults)), not_ours);

    let faults = Faults::default();
    faults.client.replace(Some(principal("other@EXAMPLE.TEST")));
    assert_eq!(refusal(log_in_with(&faults)), not_ours);

    // A KDC that does not hold the client's key.
    let wrong = log_in(&principal(CLIENT), &key(1), &principal(SERVICE), &|m| {
        let mut answer = kdc(&Faults::default(), m);
        if let Some(last) = answer.last_mut() {
            *last ^= 1;
        }
        Ok(answer)
    });
    assert!(refusal(wrong).contains("does not decrypt"));
    for garbage in [&b""[..], b"\x6b", b"\x6b\x84\xff\xff\xff\xff", &[0x30; 64]] {
        let kdc = |_: &[u8]| Ok(garbage.to_vec());
        assert!(log_in(&principal(CLIENT), &key(1), &principal(SERVICE), &kdc).is_err());
    }
}

#[test]
fn a_refusal_says_why() {
    let faults = Faults::default();
    for (code, why) in [
        (6, "it does not know the client's principal"),
        (
            14,
            "it shares no AES type with SHA-1 (17 or 18) with this client",
        ),
        (
            24,
            "the key in the keytab is not the principal's current key",
        ),
        (60, "Kerberos error 60"),
    ] {
        faults.error.set(Some(code));
        assert_eq!(
            refusal(log_in_with(&faults)),
            format!("the KDC refused the Kerberos login: {why}")
        );
    }
    assert_eq!(error_code(&[KRB_ERROR]), None);
    assert_eq!(error_code(&[KRB_ERROR, 2, 0x30, 0]), None);
    let foreign = principal("hive/h@OTHER.TEST");
    let result = log_in(&principal(CLIENT), &key(1), &foreign, &|_| {
        panic!("nothing is sent")
    });
    assert!(refusal(result).contains("another Kerberos realm"));
}

#[test]
fn a_ticket_is_not_used_for_its_last_minutes() {
    let at = |second| UNIX_EPOCH + Duration::from_secs(second);
    let faults = Faults::default();
    // It ends on 2030-01-01.
    faults.ends.set(69);
    let credential = log_in_with(&faults).unwrap();
    let end = 1_893_456_000;
    assert!(credential.is_fresh(at(end - 301)));
    assert!(!credential.is_fresh(at(end - 300)));
}

#[test]
fn a_date_is_the_calendars() {
    for (second, want) in [
        (0, (1970, 1, 1, 0, 0, 0)),
        (951_782_399, (2000, 2, 28, 23, 59, 59)),
        (951_782_400, (2000, 2, 29, 0, 0, 0)),
        (951_868_800, (2000, 3, 1, 0, 0, 0)),
        (1_735_689_599, (2024, 12, 31, 23, 59, 59)),
        (4_107_542_400, (2100, 3, 1, 0, 0, 0)),
    ] {
        let d = date(second).unwrap().0;
        assert_eq!(
            (
                d.year(),
                d.month(),
                d.day(),
                d.hour(),
                d.minute(),
                d.second()
            ),
            want
        );
    }
}

#[test]
fn a_principal_has_a_name_and_a_realm() {
    assert_eq!(principal(SERVICE).names, ["hive", "hms.example.test"]);
    for bad in [
        "", "client", "@R", "a@", "a//b@R", "a@b@R", "a\\/b@R", "a b@R", "ä@R",
    ] {
        assert_eq!(Principal::parse(bad), None, "{bad}");
    }
}

#[test]
fn numbers_are_read_signed_or_unsigned() {
    for n in [0, 1, 127, 128, 0x7fff_ffff, 0x8000_0000, u32::MAX] {
        assert_eq!(number(&integer(n)), Some(n));
    }
    assert_eq!(number(&IntegerAsn1(vec![0xff])), Some(u32::MAX));
    assert_eq!(number(&IntegerAsn1(vec![1, 0, 0, 0, 0])), None);
    assert_eq!(number(&IntegerAsn1(vec![0; 6])), None);
}
