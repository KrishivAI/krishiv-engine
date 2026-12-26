// SPDX-License-Identifier: Apache-2.0
//! A Kerberos login with a keytab key (RFC 4120) and the GSS-API context it opens to a service (RFC 4121).
//!
//! One realm: the service must be in the client's. The messages come from `picky-krb`; how they are asked for, checked
//! and answered is here. Every answer is tied to its request: the ticket by the nonce and the names under the key
//! only the KDC shares, the service by the time this client sent.

use std::io;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use picky_asn1::bit_string::BitString;
use picky_asn1::date::GeneralizedTime;
use picky_asn1::restricted_string::IA5String;
use picky_asn1::wrapper::{
    Asn1SequenceOf, BitStringAsn1, ExplicitContextTag0, ExplicitContextTag1, ExplicitContextTag2,
    ExplicitContextTag3, ExplicitContextTag4, ExplicitContextTag5, ExplicitContextTag6,
    ExplicitContextTag7, ExplicitContextTag8, GeneralizedTimeAsn1, IntegerAsn1, OctetStringAsn1,
    Optional,
};
use picky_krb::constants::key_usages::{
    AP_REP_ENC, AP_REQ_AUTHENTICATOR, AS_REP_ENC, AS_REQ_TIMESTAMP, TGS_REP_ENC_SESSION_KEY,
    TGS_REQ_PA_DATA_AP_REQ_AUTHENTICATOR, TGS_REQ_PA_DATA_AP_REQ_AUTHENTICATOR_CKSUM,
};
use picky_krb::data_types::{
    Authenticator, AuthenticatorInner, Checksum, EncApRepPart, EncryptedData, EncryptionKey,
    KerberosStringAsn1, KerberosTime, PaData, PaEncTsEnc, PrincipalName, Ticket,
};
use picky_krb::messages::{
    ApRep, ApReq, ApReqInner, AsRep, AsReq, EncAsRepPart, EncKdcRepPart, EncTgsRepPart, KdcRep,
    KdcReq, KdcReqBody, TgsRep, TgsReq,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::gss_tokens::{Channel, Key, SEALED_OVERHEAD, Side, invalid, random};
use super::sasl::{GssContext, Unwrapped};

/// The Kerberos mechanism's object identifier (1.2.840.113554.1.2.2) with its tag and length.
const MECHANISM: [u8; 11] = [6, 9, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 1, 2, 2];
/// `ERROR` answers of a KDC or a service start with this byte.
const KRB_ERROR: u8 = 0x7e;
/// Mutual authentication, replay and order detection, encryption and signatures.
const CONTEXT_FLAGS: u32 = 2 | 4 | 8 | 16 | 32;
/// The checksum type of the context's flags (RFC 4121, section 4.1.1).
const FLAGS_CHECKSUM: u32 = 0x8003;
/// The AES types with SHA-1, strongest first.
const KEY_TYPES: [u32; 2] = [18, 17];
/// A ticket is not used for its last minutes: the clocks may differ by as much.
const SPARE: Duration = Duration::from_secs(300);

/// Sends one message to the KDC and returns its answer.
pub(crate) type Exchange<'a> = &'a dyn Fn(&[u8]) -> io::Result<Vec<u8>>;

fn refused(what: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, what.into())
}

/// A principal, `name[/instance]@REALM`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Principal {
    names: Vec<String>,
    realm: String,
}

impl Principal {
    /// `None` when `text` has no realm, an empty part, or a character that needs an escape.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let (name, realm) = text.split_once('@')?;
        let names: Vec<String> = name.split('/').map(str::to_owned).collect();
        let plain = |s: &str| {
            !s.is_empty()
                && s.bytes()
                    .all(|b| b.is_ascii_graphic() && !matches!(b, b'\\' | b'@' | b'/'))
        };
        (names.iter().all(|n| plain(n)) && plain(realm)).then(|| Self {
            names,
            realm: realm.to_owned(),
        })
    }

    pub(crate) fn is_in_realm_of(&self, other: &Self) -> bool {
        self.realm == other.realm
    }

    fn ticket_service(realm: &str) -> Self {
        Self {
            names: vec!["krbtgt".to_owned(), realm.to_owned()],
            realm: realm.to_owned(),
        }
    }

    fn encode(&self, kind: u32) -> io::Result<PrincipalName> {
        let names = self
            .names
            .iter()
            .map(|n| text(n))
            .collect::<io::Result<Vec<_>>>()?;
        Ok(PrincipalName {
            name_type: ExplicitContextTag0::from(integer(kind)),
            name_string: ExplicitContextTag1::from(Asn1SequenceOf::from(names)),
        })
    }

    /// Whether `name` in `realm` is this principal. The type of a name is only a hint (RFC 4120, section 6.2).
    fn is(&self, name: &PrincipalName, realm: &KerberosStringAsn1) -> bool {
        let names = &name.name_string.0.0;
        realm.0.as_bytes() == self.realm.as_bytes()
            && names.len() == self.names.len()
            && names
                .iter()
                .zip(&self.names)
                .all(|(a, b)| a.0.as_bytes() == b.as_bytes())
    }
}

fn text(s: &str) -> io::Result<KerberosStringAsn1> {
    IA5String::from_string(s.to_owned())
        .map(KerberosStringAsn1::from)
        .map_err(|_| invalid("a Kerberos name is not ASCII"))
}

fn integer(n: u32) -> IntegerAsn1 {
    IntegerAsn1::from_bytes_be_unsigned(n.to_be_bytes().to_vec())
}

/// A 32-bit number, which some implementations send as a signed one.
fn number(n: &IntegerAsn1) -> Option<u32> {
    let bytes = n.as_signed_bytes_be();
    if bytes.len() > 5 {
        return None;
    }
    let start: i64 = if n.is_negative() { -1 } else { 0 };
    let n = bytes.iter().fold(start, |v, b| (v << 8) | i64::from(*b));
    u32::try_from(n)
        .ok()
        .or_else(|| i32::try_from(n).ok().map(i32::cast_unsigned))
}

fn flags(n: u32) -> BitStringAsn1 {
    BitStringAsn1::from(BitString::with_bytes(n.to_be_bytes().to_vec()))
}

fn encode(message: &impl Serialize) -> io::Result<Vec<u8>> {
    picky_asn1_der::to_vec(message).map_err(|_| io::Error::other("cannot write a Kerberos message"))
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    picky_asn1_der::from_bytes(bytes).map_err(|_| invalid("a Kerberos message is malformed"))
}

/// A moment as Kerberos writes it: the second, and the microsecond in it.
fn moment(at: SystemTime) -> io::Result<(KerberosTime, u32)> {
    let since = at
        .duration_since(UNIX_EPOCH)
        .map_err(|_| io::Error::other("the system clock is before 1970"))?;
    date(since.as_secs())
        .map(|d| (d, since.subsec_micros()))
        .ok_or_else(|| io::Error::other("the system clock is too far in the future"))
}

/// The date of a second since 1970, from the days since 0000-03-01, so that a leap day ends its year.
fn date(second: u64) -> Option<KerberosTime> {
    let days = second / 86_400 + 719_468;
    let (era, day) = (days / 146_097, days % 146_097);
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let day = day - (153 * month + 2) / 5 + 1;
    let (month, next) = if month < 10 {
        (month + 3, 0)
    } else {
        (month - 9, 1)
    };
    let byte = |n: u64| u8::try_from(n).ok();
    GeneralizedTime::new(
        u16::try_from(era * 400 + year + next).ok()?,
        byte(month)?,
        byte(day)?,
        byte(second / 3_600 % 24)?,
        byte(second / 60 % 60)?,
        byte(second % 60)?,
    )
    .map(GeneralizedTimeAsn1::from)
}

/// The tag, content and rest of the DER value at the front of `bytes`.
fn element(bytes: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&[tag, first], rest) = bytes.split_first_chunk::<2>()?;
    let (length, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        let (length, rest) = rest.split_at_checked(usize::from(first & 0x7f))?;
        if !(1..=4).contains(&length.len()) {
            return None;
        }
        let length = length.iter().fold(0_u32, |v, b| (v << 8) | u32::from(*b));
        (usize::try_from(length).ok()?, rest)
    };
    let (content, rest) = rest.split_at_checked(length)?;
    Some((tag, content, rest))
}

/// The code of a `KRB-ERROR`. Read here, as `picky-krb` cannot read one that carries the client's microseconds.
fn error_code(message: &[u8]) -> Option<u32> {
    let (KRB_ERROR, sequence, _) = element(message)? else {
        return None;
    };
    let (0x30, mut fields, _) = element(sequence)? else {
        return None;
    };
    while let Some((tag, content, rest)) = element(fields) {
        if tag == 0xa6 {
            let (2, code, _) = element(content)? else {
                return None;
            };
            return number(&IntegerAsn1(code.to_vec()));
        }
        fields = rest;
    }
    None
}

/// The error for a `KRB-ERROR` answer; its own text is not shown, since anyone on the way can write it.
fn check_error(who: &str, answer: &[u8]) -> io::Result<()> {
    if answer.first() != Some(&KRB_ERROR) {
        return Ok(());
    }
    let why = match error_code(answer) {
        Some(6) => "it does not know the client's principal".to_owned(),
        Some(7) => "it does not know the service's principal".to_owned(),
        Some(14) => "it shares no AES type with SHA-1 (17 or 18) with this client".to_owned(),
        Some(18) => "the client's principal is locked or has expired".to_owned(),
        Some(23) => "the key of the client's principal has expired".to_owned(),
        Some(24) => "the key in the keytab is not the principal's current key".to_owned(),
        Some(31 | 41) => "it cannot read the ticket (its own key may have changed)".to_owned(),
        Some(32) => "the ticket has expired".to_owned(),
        Some(37) => "the clocks differ too much".to_owned(),
        Some(code) => format!("Kerberos error {code}"),
        None => "an error it does not name".to_owned(),
    };
    Err(refused(format!("{who} refused the Kerberos login: {why}")))
}

/// A ticket for a service, with the key this client shares with it.
pub(crate) struct Credential {
    client: Principal,
    ticket: Ticket,
    key: Key,
    ends: KerberosTime,
}

impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credential")
            .field("client", &self.client)
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl Credential {
    /// Whether the ticket can still be used `at`.
    pub(crate) fn is_fresh(&self, at: SystemTime) -> bool {
        moment(at + SPARE).is_ok_and(|(at, _)| at.0 < self.ends.0)
    }

    /// This client's proof that it holds the key, for a request whose body `checksum` signs.
    fn proof(
        &self,
        usage: i32,
        checksum: Checksum,
        at: &(KerberosTime, u32),
        inside: Option<(&Key, u32)>,
        mutual: bool,
    ) -> io::Result<Vec<u8>> {
        let (subkey, sequence) = inside.unzip();
        let authenticator = Authenticator::from(AuthenticatorInner {
            authenticator_vno: ExplicitContextTag0::from(integer(5)),
            crealm: ExplicitContextTag1::from(text(&self.client.realm)?),
            cname: ExplicitContextTag2::from(self.client.encode(1)?),
            cksum: Optional::from(Some(ExplicitContextTag3::from(checksum))),
            cusec: ExplicitContextTag4::from(integer(at.1)),
            ctime: ExplicitContextTag5::from(at.0.clone()),
            subkey: Optional::from(subkey.map(|k| {
                ExplicitContextTag6::from(EncryptionKey {
                    key_type: ExplicitContextTag0::from(integer(k.kind())),
                    key_value: ExplicitContextTag1::from(OctetStringAsn1(k.bytes().to_vec())),
                })
            })),
            seq_number: Optional::from(sequence.map(|n| ExplicitContextTag7::from(integer(n)))),
            authorization_data: Optional::from(None),
        });
        encode(&ApReq::from(ApReqInner {
            pvno: ExplicitContextTag0::from(integer(5)),
            msg_type: ExplicitContextTag1::from(integer(14)),
            ap_options: ExplicitContextTag2::from(flags(if mutual { 1 << 29 } else { 0 })),
            ticket: ExplicitContextTag3::from(self.ticket.clone()),
            authenticator: ExplicitContextTag4::from(sealed(
                &self.key,
                usage,
                &encode(&authenticator)?,
            )?),
        }))
    }
}

fn sealed(key: &Key, usage: i32, plain: &[u8]) -> io::Result<EncryptedData> {
    Ok(EncryptedData {
        etype: ExplicitContextTag0::from(integer(key.kind())),
        kvno: Optional::from(None),
        cipher: ExplicitContextTag2::from(OctetStringAsn1(key.encrypt(usage, plain)?)),
    })
}

fn open(key: &Key, usage: i32, part: &EncryptedData) -> io::Result<Vec<u8>> {
    if number(&part.etype.0) != Some(key.kind()) {
        return Err(invalid("a Kerberos message is under a key of another type"));
    }
    key.decrypt(usage, &part.cipher.0.0)
}

fn padata(
    kind: u32,
    data: Vec<u8>,
) -> Optional<Option<ExplicitContextTag3<Asn1SequenceOf<PaData>>>> {
    Optional::from(Some(ExplicitContextTag3::from(Asn1SequenceOf::from(vec![
        PaData {
            padata_type: ExplicitContextTag1::from(integer(kind)),
            padata_data: ExplicitContextTag2::from(OctetStringAsn1(data)),
        },
    ]))))
}

/// The body of a request for a ticket to `service`, and the nonce its answer must carry.
fn request(
    client: Option<&Principal>,
    service: &Principal,
    kinds: &[u32],
) -> io::Result<(KdcReqBody, u32)> {
    // 31 bits: some KDCs read the nonce as a signed number.
    let nonce = u32::from_be_bytes(random()?) >> 1;
    // As long as the KDC allows: the date other clients send for it.
    let till = GeneralizedTime::new(2037, 9, 13, 2, 48, 5)
        .ok_or_else(|| io::Error::other("cannot write a Kerberos time"))?;
    let kinds: Vec<IntegerAsn1> = kinds.iter().copied().map(integer).collect();
    let body = KdcReqBody {
        kdc_options: ExplicitContextTag0::from(flags(0)),
        cname: Optional::from(
            client
                .map(|c| c.encode(1).map(ExplicitContextTag1::from))
                .transpose()?,
        ),
        realm: ExplicitContextTag2::from(text(&service.realm)?),
        sname: Optional::from(Some(ExplicitContextTag3::from(service.encode(2)?))),
        from: Optional::from(None),
        till: ExplicitContextTag5::from(GeneralizedTimeAsn1::from(till)),
        rtime: Optional::from(None),
        nonce: ExplicitContextTag7::from(integer(nonce)),
        etype: ExplicitContextTag8::from(Asn1SequenceOf::from(kinds)),
        addresses: Optional::from(None),
        enc_authorization_data: Optional::from(None),
        additional_tickets: Optional::from(None),
    };
    Ok((body, nonce))
}

/// The credential in the KDC's answer, once its sealed `part` is shown to answer this request.
fn credential(
    client: &Principal,
    service: &Principal,
    nonce: u32,
    answer: KdcRep,
    part: &EncKdcRepPart,
) -> io::Result<Credential> {
    if number(&part.nonce.0) != Some(nonce)
        || !service.is(&part.sname.0, &part.srealm.0)
        || !client.is(&answer.cname.0, &answer.crealm.0)
    {
        return Err(invalid("the KDC's answer is not for this request"));
    }
    let kind = number(&part.key.0.key_type.0)
        .ok_or_else(|| invalid("a Kerberos key is of a type this client cannot use"))?;
    Ok(Credential {
        client: client.clone(),
        ticket: answer.ticket.0,
        key: Key::new(kind, part.key.0.key_value.0.0.clone())?,
        ends: part.end_time.0.clone(),
    })
}

/// Logs `client` in with its keytab `key` and returns a ticket for `service`.
///
/// # Errors
/// `PermissionDenied` when the KDC refuses or the service is in another realm, `InvalidData` for an answer that does
/// not fit the request, else what `kdc` returns.
pub(crate) fn log_in(
    client: &Principal,
    key: &Key,
    service: &Principal,
    kdc: Exchange<'_>,
) -> io::Result<Credential> {
    if !service.is_in_realm_of(client) {
        return Err(refused(
            "the service is in another Kerberos realm than the client, which is not supported",
        ));
    }
    let grants = Principal::ticket_service(&client.realm);
    let (body, nonce) = request(Some(client), &grants, &[key.kind()])?;
    let (now, micros) = moment(SystemTime::now())?;
    let stamp = encode(&PaEncTsEnc {
        patimestamp: ExplicitContextTag0::from(now),
        pausec: Optional::from(Some(ExplicitContextTag1::from(integer(micros)))),
    })?;
    let answer = kdc(&encode(&AsReq::from(KdcReq {
        pvno: ExplicitContextTag1::from(integer(5)),
        msg_type: ExplicitContextTag2::from(integer(10)),
        padata: padata(2, encode(&sealed(key, AS_REQ_TIMESTAMP, &stamp)?)?),
        req_body: ExplicitContextTag4::from(body),
    }))?)?;
    check_error("the KDC", &answer)?;
    let answer = decode::<AsRep>(&answer)?.0;
    let plain = open(key, AS_REP_ENC, &answer.enc_part.0)?;
    // Some KDCs use the other exchange's tag here (RFC 4120, section 5.4.2).
    let part = decode::<EncAsRepPart>(&plain)
        .map(|p| p.0)
        .or_else(|_| decode::<EncTgsRepPart>(&plain).map(|p| p.0))?;
    let grant = credential(client, &grants, nonce, answer, &part)?;

    let (body, nonce) = request(None, service, &KEY_TYPES)?;
    let (kind, sum) = grant
        .key
        .checksum(TGS_REQ_PA_DATA_AP_REQ_AUTHENTICATOR_CKSUM, &encode(&body)?)?;
    let proof = grant.proof(
        TGS_REQ_PA_DATA_AP_REQ_AUTHENTICATOR,
        Checksum {
            cksumtype: ExplicitContextTag0::from(integer(kind)),
            checksum: ExplicitContextTag1::from(OctetStringAsn1(sum)),
        },
        &moment(SystemTime::now())?,
        None,
        false,
    )?;
    let answer = kdc(&encode(&TgsReq::from(KdcReq {
        pvno: ExplicitContextTag1::from(integer(5)),
        msg_type: ExplicitContextTag2::from(integer(12)),
        padata: padata(1, proof),
        req_body: ExplicitContextTag4::from(body),
    }))?)?;
    check_error("the KDC", &answer)?;
    let answer = decode::<TgsRep>(&answer)?.0;
    let plain = open(&grant.key, TGS_REP_ENC_SESSION_KEY, &answer.enc_part.0)?;
    let part = decode::<EncTgsRepPart>(&plain)?.0;
    credential(client, service, nonce, answer, &part)
}

/// `body` as a token of the Kerberos mechanism, of the kind `id`.
fn token(id: [u8; 2], body: &[u8]) -> io::Result<Vec<u8>> {
    let length = MECHANISM.len() + id.len() + body.len();
    let mut out = vec![0x60];
    match u8::try_from(length) {
        Ok(n) if n < 0x80 => out.push(n),
        _ => {
            let bytes = u32::try_from(length)
                .map_err(io::Error::other)?
                .to_be_bytes();
            let used: Vec<u8> = bytes.into_iter().skip_while(|b| *b == 0).collect();
            out.push(0x80 | u8::try_from(used.len()).map_err(io::Error::other)?);
            out.extend(used);
        }
    }
    out.extend(MECHANISM);
    out.extend(id);
    out.extend_from_slice(body);
    Ok(out)
}

/// The kind and the body of a token of the Kerberos mechanism.
fn token_body(token: &[u8]) -> Option<([u8; 2], &[u8])> {
    let (0x60, content, []) = element(token)? else {
        return None;
    };
    let (id, body) = content.strip_prefix(&MECHANISM)?.split_first_chunk::<2>()?;
    Some((*id, body))
}

enum State {
    New,
    /// The service has the ticket. It proves that it could read it by the time it was sent.
    Asked {
        at: (KerberosTime, u32),
        subkey: Key,
    },
    Open {
        channel: Channel,
        received: u64,
    },
    Failed,
}

/// A context with the service of a [`Credential`], in which both sides prove who they are.
pub(crate) struct Context {
    credential: Arc<Credential>,
    state: State,
    sent: u64,
}

impl Context {
    pub(crate) fn new(credential: Arc<Credential>) -> Self {
        Self {
            credential,
            state: State::New,
            sent: 0,
        }
    }

    fn ask(&mut self) -> io::Result<Vec<u8>> {
        let subkey = self.credential.key.fresh()?;
        // 30 bits, as Java and MIT start: no peer reads it as a negative number.
        let sequence = u32::from_be_bytes(random()?) >> 2;
        // The length and the bytes of the (absent) channel binding, then the flags, all little-endian.
        let mut binding = vec![16, 0, 0, 0];
        binding.extend([0; 16]);
        binding.extend(CONTEXT_FLAGS.to_le_bytes());
        let at = moment(SystemTime::now())?;
        let proof = self.credential.proof(
            AP_REQ_AUTHENTICATOR,
            Checksum {
                cksumtype: ExplicitContextTag0::from(integer(FLAGS_CHECKSUM)),
                checksum: ExplicitContextTag1::from(OctetStringAsn1(binding)),
            },
            &at,
            Some((&subkey, sequence)),
            true,
        )?;
        self.sent = u64::from(sequence);
        self.state = State::Asked { at, subkey };
        token([1, 0], &proof)
    }

    fn check(&self, answer: &[u8], at: &(KerberosTime, u32), subkey: Key) -> io::Result<State> {
        let malformed = || invalid("the service's answer to the Kerberos login is malformed");
        let (id, body) = token_body(answer).ok_or_else(malformed)?;
        if id == [3, 0] {
            check_error("the service", body)?;
        }
        if id != [2, 0] {
            return Err(malformed());
        }
        let answer = decode::<ApRep>(body)?.0;
        let plain = open(&self.credential.key, AP_REP_ENC, &answer.enc_part.0)?;
        let part = decode::<EncApRepPart>(&plain)?.0;
        if part.ctime.0 != at.0 || number(&part.cusec.0) != Some(at.1) {
            return Err(refused("the service did not prove who it is"));
        }
        let received = part
            .seq_number
            .0
            .as_ref()
            .and_then(|n| number(&n.0))
            .map(u64::from)
            .ok_or_else(malformed)?;
        // A subkey of the service is optional; Java's metastore sends none, and this client's is used.
        let channel = match &part.subkey.0 {
            Some(theirs) => Channel {
                key: Key::new(
                    number(&theirs.0.key_type.0).ok_or_else(malformed)?,
                    theirs.0.key_value.0.0.clone(),
                )?,
                acceptor_key: true,
            },
            None => Channel {
                key: subkey,
                acceptor_key: false,
            },
        };
        Ok(State::Open { channel, received })
    }
}

fn not_open() -> io::Error {
    io::Error::other("the Kerberos context is not open")
}

impl GssContext for Context {
    fn step(&mut self, token: Option<&[u8]>) -> io::Result<Vec<u8>> {
        // A step that fails leaves a context that cannot be used.
        match (std::mem::replace(&mut self.state, State::Failed), token) {
            (State::New, None) => self.ask(),
            (State::Asked { at, subkey }, Some(answer)) => {
                self.state = self.check(answer, &at, subkey)?;
                Ok(Vec::new())
            }
            _ => Err(not_open()),
        }
    }

    fn is_established(&self) -> bool {
        matches!(self.state, State::Open { .. })
    }

    fn wrap(&mut self, data: &[u8], seal: bool) -> io::Result<Vec<u8>> {
        let State::Open { channel, .. } = &self.state else {
            return Err(not_open());
        };
        let token = channel.wrap(Side::Initiator, self.sent, data, seal)?;
        self.sent += 1;
        Ok(token)
    }

    fn unwrap(&mut self, token: &[u8]) -> io::Result<Unwrapped> {
        let State::Open { channel, received } = &mut self.state else {
            return Err(not_open());
        };
        let message = channel.unwrap(Side::Acceptor, *received, token)?;
        *received += 1;
        Ok(message)
    }

    fn overhead(&self) -> usize {
        SEALED_OVERHEAD
    }
}

#[cfg(test)]
#[path = "kerberos_tests.rs"]
mod tests;
