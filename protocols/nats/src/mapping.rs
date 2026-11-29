//! How pub's message model maps onto NATS messages.
//!
//! A NATS message is a subject, an optional reply subject, optional headers (string pairs, a
//! name may repeat) and a payload of bytes. So:
//! - `content-type` is the `Content-Type` header,
//! - `-H 'Nats-…: value'` headers go out as they are (`Nats-Msg-Id`, which JetStream uses to drop
//!   duplicates; pub's `message-id` is set by the server, as for every protocol),
//! - `reply-to` is the reply subject,
//! - properties are headers (their values as strings);
//! - received: the subject is the `destination`, `Nats-Msg-Id` the `message-id`, other headers
//!   become properties, and a status
//!   line (`503 No Responders`) is the protocol header `status`.

use pub_core::{Field, Message, Value};

use crate::codec::Delivery;

pub const MESSAGE_ID: &str = "Nats-Msg-Id";
pub const CONTENT_TYPE: &str = "Content-Type";

/// Fields this module can send.
pub const SEND_FIELDS: &[Field] = &[Field::ContentType, Field::ReplyTo];

/// `-H` names sent as raw NATS headers rather than properties.
pub const PROTOCOL_HEADERS: &[&str] = &["Nats-*"];

/// Header names a property may not use: they carry fields, or NATS and JetStream read them.
pub const RESERVED: &[&str] = &[MESSAGE_ID, CONTENT_TYPE, "Nats-*"];

/// Message -> (reply subject, headers).
pub fn outgoing(msg: &Message) -> (Option<String>, Vec<(String, String)>) {
    let mut headers = Vec::new();
    if let Some(ct) = msg.field(Field::ContentType) {
        headers.push((CONTENT_TYPE.to_string(), ct.to_string()));
    }
    headers.extend(
        msg.properties
            .iter()
            .map(|p| (p.name.clone(), p.value.to_string())),
    );
    headers.extend(msg.protocol.iter().cloned());
    (msg.field(Field::ReplyTo).map(str::to_string), headers)
}

/// MSG/HMSG -> Message.
pub fn incoming(d: Delivery, status: Option<String>, headers: Vec<(String, String)>) -> Message {
    let mut msg = Message::new(d.payload);
    msg.fields.insert(Field::Destination, d.subject);
    if let Some(r) = d.reply {
        msg.fields.insert(Field::ReplyTo, r);
    }
    if let Some(s) = status {
        msg.protocol.push(("status".into(), s));
    }
    for (k, v) in headers {
        if k.eq_ignore_ascii_case(MESSAGE_ID) {
            msg.fields.entry(Field::MessageId).or_insert(v);
        } else if k.eq_ignore_ascii_case(CONTENT_TYPE) {
            msg.fields.entry(Field::ContentType).or_insert(v);
        } else if msg.property(&k).is_none() {
            // A repeated header keeps its first value.
            msg.properties.push(pub_core::message::Property {
                name: k,
                value: Value::String(v),
            });
        }
    }
    msg
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_ways() {
        let mut m = Message::new("hi");
        m.protocol.push(("Nats-Msg-Id".into(), "m1".into()));
        m.set_field(Field::ReplyTo, "replies.1").unwrap();
        m.set_property("orderId", Value::Long(42));
        let (reply, headers) = outgoing(&m);
        assert_eq!(reply.as_deref(), Some("replies.1"));
        assert_eq!(
            headers,
            [
                ("orderId".to_string(), "42".to_string()),
                ("Nats-Msg-Id".to_string(), "m1".to_string())
            ]
        );

        let d = Delivery {
            subject: "orders.new".into(),
            sid: "1".into(),
            reply: Some("r".into()),
            headers: None,
            payload: b"hi".to_vec(),
        };
        let m = incoming(d, Some("503".into()), headers);
        assert_eq!(m.field(Field::Destination), Some("orders.new"));
        assert_eq!(m.field(Field::MessageId), Some("m1"));
        assert_eq!(m.field(Field::ReplyTo), Some("r"));
        assert_eq!(m.property("orderId"), Some(&Value::String("42".into())));
        assert_eq!(m.protocol, [("status".to_string(), "503".to_string())]);
    }
}
