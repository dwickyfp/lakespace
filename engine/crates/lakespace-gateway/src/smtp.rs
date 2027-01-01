//! Mail delivery for email notification integrations (grammar/ddl.md §5a,
//! `TYPE = EMAIL`): one message to its recipients through the integration's
//! SMTP relay.
//!
//! - **TLS always.** `smtps://` speaks TLS from the start (port 465 by
//!   default); `smtp://` must offer `STARTTLS` (port 587 by default), or
//!   nothing is sent. The relay's certificate is checked with the
//!   platform's roots and must name its host. The relay's user and
//!   password are sent only inside TLS, with `AUTH PLAIN`.
//! - **Never inside.** The relay's host is resolved and checked as a
//!   webhook's is ([`crate::notifications::checked_address`]): an address in
//!   an internal range is never reached.
//! - **Fixed reasons.** A failure keeps the step and the reply code
//!   (`SMTP 550 at RCPT`), never the relay's text, which may echo an
//!   address or a secret. A 4xx reply or a network failure is tried again
//!   later; a 5xx reply fails the message.
//! - **The message.** Plain text in UTF-8, base64 encoded (so no line of it
//!   starts with a dot), with a `Message-ID` from the notification's ID so
//!   a receiver can drop a second copy after a retry.

use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use zeroize::Zeroizing;

use crate::notifications::{Attempt, Resolve, checked_address};

/// The whole exchange with the relay, from connecting to `QUIT`.
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);
/// The longest reply line read from the relay.
const MAX_LINE: usize = 4096;

/// A relay URL, read: `smtps://` or `smtp://`, credentials, host and port.
pub struct Relay {
    pub implicit_tls: bool,
    pub host: String,
    pub port: u16,
    pub credentials: Option<(Zeroizing<String>, Zeroizing<String>)>,
}

impl std::fmt::Debug for Relay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Relay")
            .field("implicit_tls", &self.implicit_tls)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("credentials", &self.credentials.as_ref().map(|_| "..."))
            .finish()
    }
}

fn percent_decoded(text: &str) -> Option<Zeroizing<String>> {
    let bytes = text.as_bytes();
    let mut out = Zeroizing::new(Vec::with_capacity(bytes.len()));
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = text.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out.to_vec()).ok().map(Zeroizing::new)
}

impl Relay {
    /// Reads a relay URL the session checked with
    /// [`lakespace_sql::plan::notifications::smtp_url`]; checked again here,
    /// since the stored row is only data.
    pub fn parse(url: &str) -> Result<Self, Attempt> {
        let invalid = || Attempt::Refused("the SMTP URL is not valid".into());
        let checked = lakespace_sql::plan::notifications::smtp_url(url).map_err(|_| invalid())?;
        let lower = url.to_ascii_lowercase();
        let (implicit_tls, rest) = if lower.starts_with("smtps://") {
            (true, &url[8..])
        } else {
            (false, &url[7..])
        };
        let authority = rest.strip_suffix('/').unwrap_or(rest);
        let (userinfo, hostport) = match authority.rsplit_once('@') {
            Some((u, h)) => (Some(u), h),
            None => (None, authority),
        };
        let credentials = match userinfo {
            Some(u) => {
                let (user, password) = u.split_once(':').unwrap_or((u, ""));
                Some((
                    percent_decoded(user).ok_or_else(invalid)?,
                    percent_decoded(password).ok_or_else(invalid)?,
                ))
            }
            None => None,
        };
        let port = match hostport.rsplit_once(':') {
            Some((_, p)) if !hostport.ends_with(']') => p.parse::<u16>().map_err(|_| invalid())?,
            _ if implicit_tls => 465,
            _ => 587,
        };
        Ok(Relay {
            implicit_tls,
            host: checked.host().to_owned(),
            port,
            credentials,
        })
    }
}

/// One mail: the sender, its recipients, the subject and the text.
#[derive(Debug, Clone)]
pub struct Mail {
    pub id: String,
    pub from: String,
    pub to: Vec<String>,
    pub subject: String,
    pub text: String,
}

/// `=?UTF-8?B?...?=` when `text` is not plain ASCII.
fn header_text(text: &str) -> String {
    if text.bytes().all(|b| (0x20..0x7f).contains(&b)) {
        text.to_owned()
    } else {
        format!("=?UTF-8?B?{}?=", STANDARD.encode(text))
    }
}

impl Mail {
    /// The message as sent after `DATA`, ending with the lone dot.
    pub fn data(&self, date: chrono::DateTime<chrono::Utc>) -> String {
        let body = STANDARD.encode(self.text.as_bytes());
        let mut lines = vec![
            format!("From: <{}>", self.from),
            format!(
                "To: {}",
                self.to
                    .iter()
                    .map(|a| format!("<{a}>"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            format!("Subject: {}", header_text(&self.subject)),
            format!("Date: {}", date.to_rfc2822()),
            format!("Message-ID: <{}@lakespace.notifications>", self.id),
            format!("X-LakeSpace-Notification-Id: {}", self.id),
            "MIME-Version: 1.0".into(),
            "Content-Type: text/plain; charset=utf-8".into(),
            "Content-Transfer-Encoding: base64".into(),
            String::new(),
        ];
        lines.extend(
            body.as_bytes()
                .chunks(76)
                .map(|c| String::from_utf8_lossy(c).into_owned()),
        );
        let mut data = lines.join("\r\n");
        data.push_str("\r\n.\r\n");
        data
    }
}

/// The relay's reply: its code and, for `EHLO`, the lines after the code.
struct Reply {
    code: u16,
    lines: Vec<String>,
}

async fn reply<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) -> Result<Reply, Attempt> {
    let mut lines = vec![];
    loop {
        let mut line = String::new();
        let n = tokio::io::AsyncReadExt::take(&mut *reader, MAX_LINE as u64)
            .read_line(&mut line)
            .await
            .map_err(|_| Attempt::Retry("the SMTP connection failed".into()))?;
        if n == 0 {
            return Err(Attempt::Retry(
                "the SMTP relay closed the connection".into(),
            ));
        }
        let line = line.trim_end_matches(['\r', '\n']);
        let code = line
            .get(..3)
            .and_then(|c| c.parse::<u16>().ok())
            .ok_or_else(|| Attempt::Retry("the SMTP relay answered out of protocol".into()))?;
        lines.push(line.get(4..).unwrap_or_default().to_owned());
        if line.as_bytes().get(3) != Some(&b'-') {
            return Ok(Reply { code, lines });
        }
    }
}

/// `step` expects a reply in `ok`; anything else fails with the code.
fn expect(step: &str, got: &Reply, ok: &[u16]) -> Result<(), Attempt> {
    if ok.contains(&got.code) {
        return Ok(());
    }
    let why = format!("SMTP {} at {step}", got.code);
    if (400..500).contains(&got.code) {
        Err(Attempt::Retry(why))
    } else {
        Err(Attempt::Refused(why))
    }
}

async fn send<W: AsyncWrite + Unpin>(writer: &mut W, line: &str) -> Result<(), Attempt> {
    writer
        .write_all(line.as_bytes())
        .await
        .map_err(|_| Attempt::Retry("the SMTP connection failed".into()))?;
    writer
        .flush()
        .await
        .map_err(|_| Attempt::Retry("the SMTP connection failed".into()))
}

/// The exchange on a connection that is already secure: the greeting
/// (unless `greeted`), `EHLO`, `AUTH PLAIN` with `credentials`, the
/// envelope, the message and `QUIT`.
pub async fn converse<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    greeted: bool,
    credentials: Option<(&str, &str)>,
    mail: &Mail,
    date: chrono::DateTime<chrono::Utc>,
) -> Result<(), Attempt> {
    let mut stream = BufReader::new(stream);
    if !greeted {
        let greeting = reply(&mut stream).await?;
        expect("the greeting", &greeting, &[220])?;
    }
    send(&mut stream, "EHLO lakespace\r\n").await?;
    let ehlo = reply(&mut stream).await?;
    expect("EHLO", &ehlo, &[250])?;
    if let Some((user, password)) = credentials {
        let plain = Zeroizing::new(format!("\0{user}\0{password}"));
        let line = Zeroizing::new(format!(
            "AUTH PLAIN {}\r\n",
            STANDARD.encode(plain.as_bytes())
        ));
        send(&mut stream, &line).await?;
        let auth = reply(&mut stream).await?;
        expect("AUTH", &auth, &[235])?;
    }
    send(&mut stream, &format!("MAIL FROM:<{}>\r\n", mail.from)).await?;
    expect("MAIL", &reply(&mut stream).await?, &[250])?;
    for to in &mail.to {
        send(&mut stream, &format!("RCPT TO:<{to}>\r\n")).await?;
        expect("RCPT", &reply(&mut stream).await?, &[250, 251])?;
    }
    send(&mut stream, "DATA\r\n").await?;
    expect("DATA", &reply(&mut stream).await?, &[354])?;
    send(&mut stream, &mail.data(date)).await?;
    expect("the message", &reply(&mut stream).await?, &[250])?;
    // The message is accepted; the answer to QUIT changes nothing.
    let _ = send(&mut stream, "QUIT\r\n").await;
    Ok(())
}

/// Before `STARTTLS`: the greeting and `EHLO`, which must offer it, then
/// `STARTTLS` itself. The connection is then ready for the TLS handshake.
pub async fn before_starttls<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
) -> Result<(), Attempt> {
    // Read byte by byte: nothing the relay sends after its answer to
    // STARTTLS may be buffered here, since it belongs to TLS.
    async fn line<S: AsyncRead + Unpin>(stream: &mut S) -> Result<String, Attempt> {
        use tokio::io::AsyncReadExt;
        let mut bytes = vec![];
        loop {
            let b = stream
                .read_u8()
                .await
                .map_err(|_| Attempt::Retry("the SMTP connection failed".into()))?;
            if b == b'\n' {
                break;
            }
            bytes.push(b);
            if bytes.len() > MAX_LINE {
                return Err(Attempt::Retry(
                    "the SMTP relay answered out of protocol".into(),
                ));
            }
        }
        Ok(String::from_utf8_lossy(&bytes)
            .trim_end_matches('\r')
            .to_owned())
    }
    async fn reply_of<S: AsyncRead + Unpin>(stream: &mut S) -> Result<Reply, Attempt> {
        let mut lines = vec![];
        loop {
            let l = line(stream).await?;
            let code = l
                .get(..3)
                .and_then(|c| c.parse::<u16>().ok())
                .ok_or_else(|| Attempt::Retry("the SMTP relay answered out of protocol".into()))?;
            lines.push(l.get(4..).unwrap_or_default().to_owned());
            if l.as_bytes().get(3) != Some(&b'-') {
                return Ok(Reply { code, lines });
            }
        }
    }
    expect("the greeting", &reply_of(stream).await?, &[220])?;
    send(stream, "EHLO lakespace\r\n").await?;
    let ehlo = reply_of(stream).await?;
    expect("EHLO", &ehlo, &[250])?;
    if !ehlo.lines.iter().any(|l| {
        l.split_whitespace()
            .next()
            .is_some_and(|w| w.eq_ignore_ascii_case("STARTTLS"))
    }) {
        return Err(Attempt::Refused(
            "the SMTP relay does not offer STARTTLS".into(),
        ));
    }
    send(stream, "STARTTLS\r\n").await?;
    expect("STARTTLS", &reply_of(stream).await?, &[220])
}

/// The TLS client: the platform's roots, on the aws-lc provider.
fn tls() -> Result<tokio_rustls::TlsConnector, Attempt> {
    use rustls_platform_verifier::BuilderVerifierExt;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .and_then(|b| b.with_platform_verifier())
        .map_err(|_| Attempt::Retry("the TLS client could not be built".into()))?
        .with_no_client_auth();
    Ok(tokio_rustls::TlsConnector::from(Arc::new(config)))
}

/// Sends `mail` through the relay `url`, connecting only to a checked
/// address.
pub async fn deliver(url: &str, mail: &Mail, resolver: &dyn Resolve) -> Result<(), Attempt> {
    let relay = Relay::parse(url)?;
    let exchange = async {
        let address = checked_address(resolver, &relay.host, relay.port).await?;
        let mut tcp = tokio::net::TcpStream::connect(address)
            .await
            .map_err(|_| Attempt::Retry("the connection failed".into()))?;
        let name = rustls::pki_types::ServerName::try_from(relay.host.clone())
            .map_err(|_| Attempt::Refused("the SMTP URL is not valid".into()))?;
        let credentials = relay
            .credentials
            .as_ref()
            .map(|(u, p)| (u.as_str(), p.as_str()));
        let now = chrono::Utc::now();
        if !relay.implicit_tls {
            before_starttls(&mut tcp).await?;
        }
        let secure = tls()?
            .connect(name, tcp)
            .await
            .map_err(|_| Attempt::Retry("the TLS handshake failed".into()))?;
        converse(secure, !relay.implicit_tls, credentials, mail, now).await
    };
    tokio::time::timeout(DELIVERY_TIMEOUT, exchange)
        .await
        .unwrap_or_else(|_| Err(Attempt::Retry("timed out".into())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    fn mail(to: &[&str]) -> Mail {
        Mail {
            id: "0193a1b2-0000-7000-8000-000000000001".into(),
            from: "lakespace@example.com".into(),
            to: to.iter().map(|a| (*a).to_owned()).collect(),
            subject: "Task lake.ops.nightly failed".into(),
            text: ".starts with a dot\nand ends here".into(),
        }
    }

    /// A local SMTP sink: answers each command as `answers` says (the
    /// default is 250) and records what the client sent.
    async fn sink(
        stream: tokio::io::DuplexStream,
        answers: &'static [(&'static str, &'static str)],
    ) -> Vec<String> {
        let (read, mut write) = tokio::io::split(stream);
        let mut read = BufReader::new(read);
        let mut seen = vec![];
        write.write_all(b"220 sink ready\r\n").await.unwrap();
        loop {
            let mut line = String::new();
            if read.read_line(&mut line).await.unwrap() == 0 {
                return seen;
            }
            let line = line.trim_end().to_owned();
            let verb = line
                .split([' ', ':'])
                .next()
                .unwrap_or_default()
                .to_uppercase();
            seen.push(line.clone());
            // The client may close as soon as it sent QUIT.
            if verb == "QUIT" {
                return seen;
            }
            let answer = answers
                .iter()
                .find(|(v, _)| *v == verb)
                .map(|(_, a)| *a)
                .unwrap_or(match verb.as_str() {
                    "EHLO" => "250-sink\r\n250 AUTH PLAIN",
                    "AUTH" => "235 ok",
                    "DATA" => "354 go on",
                    _ => "250 ok",
                });
            write
                .write_all(format!("{answer}\r\n").as_bytes())
                .await
                .unwrap();
            if verb == "DATA" && answer.starts_with("354") {
                let mut data = String::new();
                loop {
                    let mut l = String::new();
                    read.read_line(&mut l).await.unwrap();
                    if l == ".\r\n" {
                        break;
                    }
                    data.push_str(&l);
                }
                seen.push(data);
                write.write_all(b"250 queued\r\n").await.unwrap();
            }
        }
    }

    fn at() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp(1_796_522_400, 0).unwrap()
    }

    #[tokio::test]
    async fn a_mail_reaches_a_local_smtp_sink() {
        let (client, server) = tokio::io::duplex(64 << 10);
        let recorded = tokio::spawn(sink(server, &[]));
        converse(
            client,
            false,
            Some(("relay-user", "pa:ss")),
            &mail(&["oncall@example.com", "data@example.com"]),
            at(),
        )
        .await
        .unwrap();
        let seen = recorded.await.unwrap();
        assert_eq!(seen[0], "EHLO lakespace");
        let auth = seen[1].strip_prefix("AUTH PLAIN ").unwrap();
        assert_eq!(STANDARD.decode(auth).unwrap(), b"\0relay-user\0pa:ss");
        assert_eq!(
            seen[2..6],
            [
                "MAIL FROM:<lakespace@example.com>",
                "RCPT TO:<oncall@example.com>",
                "RCPT TO:<data@example.com>",
                "DATA"
            ]
        );
        let data = &seen[6];
        assert!(
            data.contains("Subject: Task lake.ops.nightly failed\r\n"),
            "{data}"
        );
        assert!(data.contains("To: <oncall@example.com>, <data@example.com>\r\n"));
        assert!(data.contains(
            "Message-ID: <0193a1b2-0000-7000-8000-000000000001@lakespace.notifications>"
        ));
        // The body is base64: no line starts with the terminating dot.
        assert!(!data.lines().any(|l| l.starts_with('.')));
        let body: String = data.split("\r\n\r\n").nth(1).unwrap().lines().collect();
        assert_eq!(
            STANDARD.decode(body).unwrap(),
            b".starts with a dot\nand ends here"
        );
        assert_eq!(seen.last().unwrap(), "QUIT");
    }

    #[tokio::test]
    async fn relay_refusals_keep_the_step_and_code_only() {
        for (answers, expected) in [
            (
                &[("RCPT", "550 5.1.1 secret@example.com unknown")][..],
                Attempt::Refused("SMTP 550 at RCPT".into()),
            ),
            (
                &[("AUTH", "535 bad password hunter2")][..],
                Attempt::Refused("SMTP 535 at AUTH".into()),
            ),
            (
                &[("MAIL", "451 try later")][..],
                Attempt::Retry("SMTP 451 at MAIL".into()),
            ),
        ] {
            let (client, server) = tokio::io::duplex(64 << 10);
            let answers: &'static [(&'static str, &'static str)] =
                Box::leak(answers.to_vec().into_boxed_slice());
            tokio::spawn(sink(server, answers));
            let got = converse(
                client,
                false,
                Some(("u", "p")),
                &mail(&["a@example.com"]),
                at(),
            )
            .await
            .unwrap_err();
            assert_eq!(got, expected);
        }
    }

    #[tokio::test]
    async fn starttls_is_required_on_smtp() {
        // A relay that offers no STARTTLS gets nothing, not even the user.
        let (mut client, server) = tokio::io::duplex(64 << 10);
        let recorded = tokio::spawn(sink(server, &[("EHLO", "250 sink")]));
        let got = before_starttls(&mut client).await.unwrap_err();
        assert_eq!(
            got,
            Attempt::Refused("the SMTP relay does not offer STARTTLS".into())
        );
        drop(client);
        assert_eq!(recorded.await.unwrap(), ["EHLO lakespace"]);
        // One that offers it is asked, and its answer ends the plain part.
        let (mut client, server) = tokio::io::duplex(64 << 10);
        let recorded = tokio::spawn(sink(
            server,
            &[
                ("EHLO", "250-sink\r\n250 STARTTLS"),
                ("STARTTLS", "220 go ahead"),
            ],
        ));
        before_starttls(&mut client).await.unwrap();
        drop(client);
        assert_eq!(recorded.await.unwrap(), ["EHLO lakespace", "STARTTLS"]);
    }

    #[test]
    fn relay_urls_name_the_port_and_keep_the_password_out_of_debug() {
        let r = Relay::parse("smtps://ops%40example.com:p%3Ass@smtp.example.com").unwrap();
        assert!(r.implicit_tls);
        assert_eq!((r.host.as_str(), r.port), ("smtp.example.com", 465));
        let (user, password) = r.credentials.as_ref().unwrap();
        assert_eq!(
            (user.as_str(), password.as_str()),
            ("ops@example.com", "p:ss")
        );
        assert!(!format!("{r:?}").contains("p:ss"));
        let r = Relay::parse("smtp://smtp.example.com:2525").unwrap();
        assert_eq!((r.implicit_tls, r.port), (false, 2525));
        assert!(r.credentials.is_none());
        assert_eq!(Relay::parse("smtp://smtp.example.com").unwrap().port, 587);
        for bad in [
            "https://smtp.example.com",
            "smtp://10.0.0.1",
            "smtp://localhost",
            "smtp://u:p@smtp.example.com/path",
        ] {
            assert!(Relay::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_subject_that_is_not_ascii_is_encoded() {
        let mut m = mail(&["a@example.com"]);
        m.subject = "Laporan gagal — tugas malam".into();
        let data = m.data(at());
        let subject = data.lines().find(|l| l.starts_with("Subject: ")).unwrap();
        assert!(subject.starts_with("Subject: =?UTF-8?B?") && subject.is_ascii());
    }
}
