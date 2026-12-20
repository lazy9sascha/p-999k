use super::{error, fail, named_route, strict_json};
use serde_json::{Value, json};
use std::{io, path::Path};

const RECIPIENTS: &str = "p-999k_recipients";
const SEND: &str = "p-999k_send";
const WAIT: &str = "p-999k_wait";
const ASK: &str = "p-999k_ask";
const CONTINUE: &str = "continue_from_message_id";

#[derive(Clone, Copy)]
pub(super) struct Scope<'a> {
    home: &'a Path,
    sender: &'a str,
    peer: &'a str,
    bearer: &'a Path,
}

impl<'a> Scope<'a> {
    pub(super) fn new(
        home: &'a Path,
        sender: &'a str,
        peer: &'a str,
        bearer: &'a Path,
    ) -> io::Result<Self> {
        if peer == sender || peer.len() > 128 || !named_route(&format!("/{peer}/mcp")) {
            return Err(fail("invalid local MCP peer"));
        }
        Ok(Self {
            home,
            sender,
            peer,
            bearer,
        })
    }

    /// The one-call ask relay exists only for the built-in Orca app peers.
    /// Their scoped connector is the only caller of the relay journal.
    fn ask_enabled(&self) -> bool {
        crate::orca_onboard::ask_relay_enabled(self.sender, self.peer)
    }

    /// A codex-cloud connector. It keeps send and wait for that mailbox's own
    /// clients. It relays no new Orca question, but it can finish one it
    /// relayed before.
    fn reserved(&self) -> bool {
        self.sender == crate::orca_onboard::LEGACY_SENDER
    }

    fn finishes_legacy_asks(&self) -> bool {
        self.reserved() && crate::orca_onboard::ask_relay_peer(self.peer)
    }

    pub(super) fn add_relay_instructions(self, result: &mut Value) {
        let relay = if self.reserved() {
            crate::orca_onboard::reserved_sender_instructions(self.peer)
        } else if self.ask_enabled() {
            crate::orca_onboard::relay_instructions(self.peer)
        } else {
            crate::orca_onboard::legacy_relay_instructions(self.peer)
        };
        let instructions = match result["instructions"].as_str() {
            Some(hub) if !hub.is_empty() => format!("{hub}\n\n{relay}"),
            _ => relay,
        };
        result["instructions"] = json!(instructions);
    }

    fn next_wait(self, original: &str) -> Value {
        let mut next = json!({"direct_chat":{
            "tool":WAIT, "arguments":{"in_reply_to":original,"timeout_ms":10000}
        }});
        if let Some(home) = self.home.to_str()
            && !self.reserved()
        {
            let executable = std::env::current_exe().unwrap_or_else(|_| "999k".into());
            let executable = executable.to_str().unwrap_or("999k");
            next["orca_question"] = json!({
                "instruction": "For an incoming Orca orchestration question, use its message ID from the Orca envelope. Run this wait now. Exit 2 means pending. Repeat the same wait until delivery.",
                "argv": [executable, "relay-wait", "--home", home, "--original-id", original, "--orca-question-id", "<incoming Orca question ID>", "--timeout-secs", "180"]
            });
        }
        next
    }

    pub(super) fn exchange(
        self,
        method: &str,
        request: &Value,
        forward: impl FnOnce(&Value) -> io::Result<Value>,
    ) -> io::Result<Value> {
        if method == "tools/list" {
            let mut reply = forward(request)?;
            if reply.get("error").is_some() {
                return Ok(reply);
            }
            let tools = reply["result"]["tools"]
                .as_array_mut()
                .ok_or_else(|| fail("invalid local MCP tool list"))?;
            tools.retain(|tool| matches!(tool["name"].as_str(), Some(RECIPIENTS | SEND | WAIT)));
            for tool in &mut *tools {
                match tool["name"].as_str() {
                    Some(SEND) => {
                        let guidance = if self.ask_enabled() {
                            format!(
                                "For an incoming Orca orchestration question, call {ASK} with its exact Orca message ID."
                            )
                        } else if self.reserved() {
                            "Do not use this tool to relay an Orca orchestration question."
                                .to_owned()
                        } else {
                            "For an incoming Orca orchestration question, copy its exact Orca message ID into idempotency_key.".to_owned()
                        };
                        tool["description"] = json!(format!(
                            "Queue one request for {}. {guidance} In direct chat, choose a stable key. Reuse the same key on retries. Follow next_wait in the receipt to deliver the linked answer.",
                            self.peer
                        ));
                        let schema = &mut tool["inputSchema"];
                        schema["properties"]["recipient"]["const"] = json!(self.peer);
                        if let Some(properties) = schema["properties"].as_object_mut() {
                            properties.remove(CONTINUE);
                        }
                    }
                    Some(WAIT) => {
                        let guidance = "An empty result means the question is pending. Check the same original later. Return only its linked peer answer.";
                        let description = tool["description"].as_str().unwrap_or_default();
                        tool["description"] =
                            json!(format!("{description} {guidance}").trim_start());
                        let schema = &mut tool["inputSchema"];
                        let mut required =
                            schema["required"].as_array().cloned().unwrap_or_default();
                        if !required.iter().any(|field| field == "in_reply_to") {
                            required.push(json!("in_reply_to"));
                        }
                        schema["required"] = json!(required);
                        // Add the peer bounds without dropping a hub's pattern.
                        let field = &mut schema["properties"]["in_reply_to"];
                        if !field.is_object() {
                            *field = json!({"type":"string"});
                        }
                        field["minLength"] = json!(1);
                        field["maxLength"] = json!(128);
                    }
                    _ => {}
                }
            }
            if self.ask_enabled() || self.finishes_legacy_asks() {
                // The ask relay is served by this scoped connector, not the
                // hub: the journal and the Orca CLI stay on this side.
                let scope = if self.reserved() {
                    "Finish only a question that this connector relayed before. New questions are refused. "
                } else {
                    ""
                };
                tools.push(json!({
                    "name": ASK,
                    "description": format!(
                        "{scope}Relay one incoming Orca orchestration question to {}. Accepts only {{\"question_id\":\"<Orca message ID>\"}}. On pending, stop without replying or waiting. Call again on wake. Only on ready, run the completion command from the result once from this chat and stop. It posts the exact linked answer natively. Never handle answer text, declare a sender or retry a post. Keep IDs private.",
                        self.peer
                    ),
                    "inputSchema": {
                        "type":"object",
                        "properties":{"question_id":{
                            "type":"string",
                            "pattern":"^msg_[0-9A-Za-z]+$",
                            "minLength":5,
                            "maxLength":128
                        }},
                        "required":["question_id"],
                        "additionalProperties":false
                    },
                    "annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}
                }));
            }
            return Ok(reply);
        }

        let id = &request["id"];
        let canonical = request["params"]["name"]
            .as_str()
            .map(p_999k::mailbox_tools::canonical_tool_name);
        let name = canonical.as_deref();
        let args = &request["params"]["arguments"];
        match name {
            Some(RECIPIENTS) => {}
            Some(SEND)
                if args["recipient"].as_str() == Some(self.peer)
                    && args.get(CONTINUE).is_none() => {}
            Some(WAIT)
                if args["in_reply_to"]
                    .as_str()
                    .is_some_and(|id| !id.trim().is_empty() && id.len() <= 128) => {}
            // Not listed for the A2A mailbox or another sender's connector.
            Some(ASK) if !self.ask_enabled() && !self.finishes_legacy_asks() => {
                return Ok(error(
                    id.clone(),
                    -32601,
                    "Tool is outside this bot's peer scope",
                ));
            }
            Some(ASK) => {
                // Only {"question_id":"<Orca message ID>"} is accepted. No
                // arbitrary body, peer, or callback reaches the relay.
                let accepted = args.as_object().is_some_and(|fields| fields.len() == 1)
                    && args["question_id"]
                        .as_str()
                        .is_some_and(crate::async_relay::valid_question_id);
                if !accepted {
                    return Ok(error(
                        id.clone(),
                        -32602,
                        "Arguments exceed this bot's peer scope",
                    ));
                }
                let question_id = args["question_id"].as_str().unwrap_or_default();
                return match crate::async_relay::ask(
                    self.home,
                    self.sender,
                    self.bearer,
                    self.peer,
                    question_id,
                ) {
                    Ok(receipt) => Ok(json!({"jsonrpc":"2.0", "id":id, "result":{
                        "content":[{"type":"text", "text":receipt.to_string()}],
                        "isError":false
                    }})),
                    Err(err) => {
                        // Diagnostics stay off the protocol stream. The fixed
                        // reasons never echo IDs or tool error text.
                        eprintln!("Local MCP ask failed: {err}");
                        let message = match err.to_string().as_str() {
                            _ if err.kind() == io::ErrorKind::AlreadyExists => {
                                "Ask key conflict; review the request key".to_owned()
                            }
                            "relay_rebind_required" => crate::orca_onboard::rebind_error(self.peer),
                            "relay_legacy_send_unconfirmed" | "relay_legacy_request_exists" => {
                                "codex-cloud may have sent this question already. It was not sent again. Stop and tell the owner to reconcile it.".to_owned()
                            }
                            _ => "Ask failed; retry the same question ID".to_owned(),
                        };
                        Ok(error(id.clone(), -32000, &message))
                    }
                };
            }
            Some(SEND | WAIT) => {
                return Ok(error(
                    id.clone(),
                    -32602,
                    "Arguments exceed this bot's peer scope",
                ));
            }
            _ => {
                return Ok(error(
                    id.clone(),
                    -32601,
                    "Tool is outside this bot's peer scope",
                ));
            }
        }

        let mut reply = forward(request)?;
        if reply.get("error").is_some() || reply["result"]["isError"] == true {
            return Ok(reply);
        }
        if name == Some(SEND) {
            if let Ok(mut receipt) = tool_value(&reply)
                && let Some(original) = receipt["message"]["id"]
                    .as_str()
                    .or(receipt["message_id"].as_str())
            {
                receipt["next_wait"] = self.next_wait(original);
                if reply["result"].get("structuredContent").is_some() {
                    reply["result"]["structuredContent"] = receipt.clone();
                }
                if let Some(text) = reply.pointer_mut("/result/content/0/text") {
                    *text = json!(receipt.to_string());
                }
            }
            return Ok(reply);
        }

        let value = tool_value(&reply)?;
        let filtered = match name {
            Some(RECIPIENTS) => {
                let recipients = value["recipients"]
                    .as_array()
                    .ok_or_else(|| fail("invalid local MCP recipient list"))?;
                let recipients: Vec<_> = recipients
                    .iter()
                    .filter(|value| value.as_str() == Some(self.peer))
                    .take(1)
                    .collect();
                json!({"recipients":recipients, "connection_status":"unknown"})
            }
            Some(WAIT) => {
                let message = &value["message"];
                // Muse and Grok Bot return the message fields without an envelope.
                let envelope = message.get("envelope").unwrap_or(message);
                if envelope["sender"] == self.peer
                    && envelope["recipient"] == self.sender
                    && envelope["in_reply_to"] == args["in_reply_to"]
                {
                    json!({"message":message})
                } else {
                    json!({"message":null,"state":"pending","instruction":"Continue waiting with the original send receipt. For an Orca question, run its relay-wait step."})
                }
            }
            _ => unreachable!(),
        };
        // Rebuild the content from the filtered value. Alternate result fields
        // must never carry an unfiltered copy of the hub response.
        Ok(json!({"jsonrpc":"2.0", "id":id, "result":{
            "content":[{"type":"text", "text":filtered.to_string()}], "isError":false
        }}))
    }
}

pub(super) fn tool_value(reply: &Value) -> io::Result<Value> {
    let result = &reply["result"];
    if reply.get("error").is_some() || result["isError"] == true {
        return Err(fail("local MCP tool call failed"));
    }
    if let Some(value) = result.get("structuredContent") {
        return Ok(value.clone());
    }
    let text = result["content"][0]["text"]
        .as_str()
        .ok_or_else(|| fail("invalid local MCP tool response"))?;
    strict_json(text.as_bytes()).map_err(|_| fail("invalid local MCP tool response"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BEARER: &str = "/tmp/fixture-bearer";

    fn request(name: &str, args: Value) -> Value {
        json!({"id":7, "params":{"name":name, "arguments":args}})
    }

    fn response(value: Value) -> Value {
        json!({"jsonrpc":"2.0","id":7,"result":{
            "content":[{"type":"text","text":value.to_string()}],
            "structuredContent":value,
            "isError":false
        }})
    }

    #[test]
    fn relay_instructions_keep_the_hub_guidance_and_name_the_selected_peer() {
        let scope = Scope::new(
            Path::new("/tmp/fixture"),
            "orca-relay",
            "instinct",
            Path::new(BEARER),
        )
        .unwrap();
        for mut result in [json!({}), json!({"instructions":"Hub guidance."})] {
            let has_guidance = result.get("instructions").is_some();
            scope.add_relay_instructions(&mut result);
            let text = result["instructions"].as_str().unwrap();
            assert_eq!(text.starts_with("Hub guidance.\n\n"), has_guidance);
            assert!(text.contains("999K relay for instinct."));
            assert!(text.contains("p-999k_wait"));
            assert!(text.contains("linked answer"));
        }
    }

    #[test]
    fn unsupported_sender_and_peer_scopes_use_legacy_relay_instructions() {
        for (sender, peer) in [("custom-sender", "dot"), ("orca-relay", "a2a")] {
            let scope =
                Scope::new(Path::new("/tmp/fixture"), sender, peer, Path::new(BEARER)).unwrap();
            let mut result = json!({});
            scope.add_relay_instructions(&mut result);
            let text = result["instructions"].as_str().unwrap();
            assert!(text.contains("p-999k_send"));
            assert!(text.contains("p-999k_wait"));
            assert!(!text.contains("p-999k_ask"));
            assert!(text.contains("Keep IDs private"));
        }
    }

    #[test]
    fn scoped_listing_and_recipient_discovery_hide_other_tools_and_peers() {
        let scope = Scope::new(
            Path::new("/tmp/fixture"),
            "orca-relay",
            "dot",
            Path::new(BEARER),
        )
        .unwrap();
        let tools = json!([
            {"name":RECIPIENTS},
            {"name":SEND,"inputSchema":{"properties":{"recipient":{},(CONTINUE):{}}}},
            {"name":WAIT,"description":"Wait for a message.","inputSchema":{"properties":{"in_reply_to":{"type":"string","pattern":"^a$"}},"required":["timeout_ms"]}},
            {"name":"p-999k_read_thread"},
        ]);
        let list = scope
            .exchange("tools/list", &json!({"id":7}), |_| {
                Ok(json!({"result":{"tools":tools}}))
            })
            .unwrap();
        let tools = list["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 4);
        assert!(
            tools[1]["description"]
                .as_str()
                .unwrap()
                .contains("exact Orca message ID")
        );
        assert!(
            tools[2]["description"]
                .as_str()
                .unwrap()
                .starts_with("Wait for a message. An empty result")
        );
        assert_eq!(
            tools[1]["inputSchema"]["properties"]["recipient"]["const"],
            "dot"
        );
        assert!(
            tools[1]["inputSchema"]["properties"]
                .get(CONTINUE)
                .is_none()
        );
        assert_eq!(
            tools[2]["inputSchema"]["required"],
            json!(["timeout_ms", "in_reply_to"])
        );
        assert_eq!(
            tools[2]["inputSchema"]["properties"]["in_reply_to"],
            json!({"type":"string","pattern":"^a$","minLength":1,"maxLength":128})
        );
        let ask = &tools[3];
        assert_eq!(ask["name"], ASK);
        assert_eq!(ask["inputSchema"]["required"], json!(["question_id"]));
        assert_eq!(ask["inputSchema"]["additionalProperties"], false);
        assert_eq!(
            ask["inputSchema"]["properties"]["question_id"]["maxLength"],
            128
        );
        assert!(ask["description"].as_str().unwrap().contains("dot"));

        let listed = scope
            .exchange("tools/call", &request(RECIPIENTS, json!({})), |_| {
                Ok(response(json!({"recipients":["dot","cue","muse"]})))
            })
            .unwrap();
        assert_eq!(tool_value(&listed).unwrap()["recipients"], json!(["dot"]));
        assert!(listed["result"].get("structuredContent").is_none());
        assert!(!listed.to_string().contains("cue"));
    }

    #[test]
    fn scoped_requests_reject_multiple_or_wrong_peers_and_unscoped_tools() {
        let scope = Scope::new(
            Path::new("/tmp/fixture"),
            "orca-relay",
            "dot",
            Path::new(BEARER),
        )
        .unwrap();
        assert!(
            Scope::new(
                Path::new("/tmp/fixture"),
                "orca-relay",
                "dot,muse",
                Path::new(BEARER)
            )
            .is_err()
        );
        assert!(
            Scope::new(
                Path::new("/tmp/fixture"),
                "orca-relay",
                "orca-relay",
                Path::new(BEARER)
            )
            .is_err()
        );

        for (tool, args, code) in [
            (SEND, json!({"recipient":"dot,muse"}), -32602),
            (SEND, json!({"recipient":"cue"}), -32602),
            (
                SEND,
                json!({"recipient":"dot",(CONTINUE):"previous"}),
                -32602,
            ),
            (WAIT, json!({"timeout_ms":0}), -32602),
            (WAIT, json!({"in_reply_to":" "}), -32602),
            // The ask relay accepts only one question ID and nothing else.
            (ASK, json!({}), -32602),
            (ASK, json!({"question_id":"not-an-orca-id"}), -32602),
            (
                ASK,
                json!({"question_id":"msg_0123456789ab","body":"x"}),
                -32602,
            ),
            (ASK, json!({"body":"msg_0123456789ab"}), -32602),
            ("p-999k_read_thread", json!({}), -32601),
        ] {
            let denied = scope
                .exchange("tools/call", &request(tool, args), |_| {
                    panic!("out-of-scope call was forwarded")
                })
                .unwrap();
            assert_eq!(denied["error"]["code"], code);
        }

        let send = request(
            SEND,
            json!({"recipient":"dot","body":"fixture","idempotency_key":"test"}),
        );
        let sent = scope
            .exchange("tools/call", &send, |forwarded| {
                assert_eq!(forwarded, &send);
                Ok(response(json!({"state":"accepted"})))
            })
            .unwrap();
        assert_eq!(tool_value(&sent).unwrap()["state"], "accepted");
    }

    #[test]
    fn ask_reaches_the_relay_once_and_reports_failure_without_waiting() {
        // A home that cannot be opened stops the relay before any Orca call,
        // so the dispatch surfaces a fixed failure instead of a model wait.
        let missing = tempfile::tempdir().unwrap();
        let home = missing.path().join("absent-home");
        let scope = Scope::new(&home, "orca-relay", "grok-bot", Path::new(BEARER)).unwrap();
        let ask = request(ASK, json!({"question_id":"msg_0123456789ab"}));
        let failed = scope
            .exchange("tools/call", &ask, |_| {
                panic!("the ask relay never forwards to the hub")
            })
            .unwrap();
        assert_eq!(failed["error"]["code"], -32000);
        assert!(
            failed["error"]["message"]
                .as_str()
                .unwrap()
                .contains("retry the same question ID")
        );
        // The protocol reply never echoes the question or any ID.
        assert!(!failed.to_string().contains("msg_0123456789ab"));
    }

    #[test]
    fn ask_is_scoped_to_the_builtin_orca_app_peers() {
        // The A2A mailbox keeps the send/wait relay without the ask tool.
        let a2a = Scope::new(
            Path::new("/tmp/fixture"),
            "orca-relay",
            crate::a2a_receiver::MAILBOX,
            Path::new(BEARER),
        )
        .unwrap();
        let listed = a2a
            .exchange("tools/list", &json!({"id":7}), |_| {
                Ok(json!({"result":{"tools":json!([
                    {"name":RECIPIENTS},
                    {"name":SEND,"inputSchema":{"properties":{}}},
                    {"name":WAIT,"inputSchema":{"properties":{}}}
                ])}}))
            })
            .unwrap();
        let names: Vec<_> = listed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(names, [RECIPIENTS, SEND, WAIT]);
        let denied = a2a
            .exchange(
                "tools/call",
                &request(ASK, json!({"question_id":"msg_0123456789ab"})),
                |_| panic!("a2a must not reach the ask relay"),
            )
            .unwrap();
        assert_eq!(denied["error"]["code"], -32601);
        // Another sender's connector never gets the ask relay either.
        let other = Scope::new(
            Path::new("/tmp/fixture"),
            "shared-local-sender",
            "dot",
            Path::new(BEARER),
        )
        .unwrap();
        let denied = other
            .exchange(
                "tools/call",
                &request(ASK, json!({"question_id":"msg_0123456789ab"})),
                |_| panic!("another sender must not reach the ask relay"),
            )
            .unwrap();
        assert_eq!(denied["error"]["code"], -32601);
    }

    #[test]
    fn send_receipt_identifies_the_same_request_for_orca_and_direct_chat() {
        let home = Path::new("/tmp/fixture home");
        let scope = Scope::new(home, "orca-relay", "muse", Path::new(BEARER)).unwrap();
        let send = request(
            SEND,
            json!({"recipient":"muse","idempotency_key":"unrelated-key","body":"fixture"}),
        );
        for (result, structured) in [
            (
                json!({"message":{"id":"accepted-original","envelope":{"body":"fixture"}},"duplicate":false}),
                false,
            ),
            (
                json!({"message_id":"accepted-original","state":"queued","duplicate":true}),
                true,
            ),
        ] {
            let mut reply = response(result.clone());
            if !structured {
                reply["result"]
                    .as_object_mut()
                    .unwrap()
                    .remove("structuredContent");
            }
            let sent = scope.exchange("tools/call", &send, |_| Ok(reply)).unwrap();
            let mut receipt = tool_value(&sent).unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(
                    sent["result"]["content"][0]["text"].as_str().unwrap()
                )
                .unwrap(),
                receipt
            );
            let next = receipt
                .as_object_mut()
                .unwrap()
                .remove("next_wait")
                .unwrap();
            assert_eq!(receipt, result);
            assert_eq!(
                next["direct_chat"],
                json!({"tool":WAIT,"arguments":{"in_reply_to":"accepted-original","timeout_ms":10000}})
            );
            assert_eq!(
                next["orca_question"]["argv"],
                json!([
                    std::env::current_exe().unwrap(),
                    "relay-wait",
                    "--home",
                    "/tmp/fixture home",
                    "--original-id",
                    "accepted-original",
                    "--orca-question-id",
                    "<incoming Orca question ID>",
                    "--timeout-secs",
                    "180"
                ])
            );
            assert!(!next.to_string().contains("unrelated-key"));
        }
        let error = json!({"result":{"isError":true,"content":[{"type":"text","text":"denied"}]}});
        assert_eq!(
            scope
                .exchange("tools/call", &send, |_| Ok(error.clone()))
                .unwrap(),
            error
        );
    }

    #[test]
    fn scoped_wait_reveals_only_the_matching_peer_and_original() {
        let scope = Scope::new(
            Path::new("/tmp/fixture"),
            "orca-relay",
            "dot",
            Path::new(BEARER),
        )
        .unwrap();
        let wait = request(WAIT, json!({"in_reply_to":"request-a","timeout_ms":0}));
        for (sender, recipient, original, visible) in [
            ("dot", "orca-relay", "request-a", true),
            ("dot", "orca-relay", "request-b", false),
            ("muse", "orca-relay", "request-a", false),
            ("dot", "another-sender", "request-a", false),
        ] {
            let waited = scope.exchange("tools/call", &wait, |_| {
                Ok(response(json!({"message":{"envelope":{
                    "sender":sender,"recipient":recipient,"in_reply_to":original,"body":"fixture reply"
                }}})))
            }).unwrap();
            assert_eq!(!tool_value(&waited).unwrap()["message"].is_null(), visible);
            assert_eq!(waited.to_string().contains("fixture reply"), visible);
            assert_eq!(tool_value(&waited).unwrap()["state"] == "pending", !visible);
            assert!(!waited.to_string().contains("--orca-question-id"));
        }
    }

    #[test]
    fn a_codex_cloud_connector_keeps_send_and_drops_orca_relay_guidance() {
        let missing = tempfile::tempdir().unwrap();
        let home = missing.path().join("absent-home");
        let scope = Scope::new(&home, "codex-cloud", "dot", Path::new(BEARER)).unwrap();
        let mut result = json!({});
        scope.add_relay_instructions(&mut result);
        let text = result["instructions"].as_str().unwrap();
        assert!(text.contains("does not relay new Orca"), "{text}");
        assert!(!text.contains("Orca message ID"), "{text}");
        let listed = scope
            .exchange("tools/list", &json!({"id":7}), |_| {
                Ok(json!({"result":{"tools":[
                    {"name":SEND,"inputSchema":{"properties":{}}},
                    {"name":WAIT,"inputSchema":{"properties":{}}}
                ]}}))
            })
            .unwrap();
        let tools = listed["result"]["tools"].as_array().unwrap();
        let names: Vec<_> = tools.iter().map(|tool| tool["name"].clone()).collect();
        assert_eq!(names, [SEND, WAIT, ASK]);
        let send = tools[0]["description"].as_str().unwrap();
        assert!(send.contains("Do not use this tool to relay"), "{send}");
        assert!(!send.contains("Orca message ID"), "{send}");
        assert!(
            tools[2]["description"]
                .as_str()
                .unwrap()
                .starts_with("Finish only a question that this connector relayed before")
        );
        let send = request(
            SEND,
            json!({"recipient":"dot","idempotency_key":"k","body":"fixture"}),
        );
        let sent = scope
            .exchange("tools/call", &send, |_| {
                Ok(response(json!({"message":{"id":"accepted-original"}})))
            })
            .unwrap();
        let next = tool_value(&sent).unwrap()["next_wait"].clone();
        assert_eq!(next["direct_chat"]["tool"], WAIT);
        assert!(next.get("orca_question").is_none());
    }
}
