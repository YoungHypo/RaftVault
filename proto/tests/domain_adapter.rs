use prost::Message;
use proto::domain::{SubmitTransfer, TransferCommand, ValidationError};
use proto::raftvault;

#[test]
fn transfer_proto_domain_round_trip() {
    let domain = TransferCommand {
        tx_id: "tx-100".to_string(),
        from_account: 100,
        to_account: 1500,
        amount: 5,
        client_id: 7,
        serial_number: 42,
    };

    let wire: raftvault::Transfer = domain.clone().into();
    let back = TransferCommand::try_from(wire).expect("conversion must succeed");
    assert_eq!(domain, back);
}

#[test]
fn submit_transfer_rejects_invalid_amount() {
    let req = raftvault::SubmitTransferRequest {
        transfer: Some(raftvault::Transfer {
            tx_id: "tx-101".to_string(),
            from_account: 100,
            to_account: 1500,
            amount: 0,
            client_id: 1,
            serial_number: 1,
        }),
    };

    let result = SubmitTransfer::try_from(req);
    assert_eq!(result, Err(ValidationError::Zero("amount")));
}

#[test]
fn append_entries_proto_serialization_round_trip() {
    let req = raftvault::AppendEntriesRequest {
        term: 3,
        leader_id: 1,
        prev_log_index: 9,
        prev_log_term: 2,
        entries: vec![raftvault::RaftLogEntry {
            index: 10,
            term: 3,
            decision: 0,
            transfer: Some(raftvault::Transfer {
                tx_id: "tx-102".to_string(),
                from_account: 200,
                to_account: 1600,
                amount: 3,
                client_id: 2,
                serial_number: 99,
            }),
        }],
        leader_commit: 9,
    };

    let mut buf = Vec::new();
    req.encode(&mut buf).expect("encode should succeed");
    let decoded = raftvault::AppendEntriesRequest::decode(buf.as_slice())
        .expect("decode should succeed");

    assert_eq!(decoded.term, 3);
    assert_eq!(decoded.entries.len(), 1);
    assert_eq!(decoded.entries[0].index, 10);
    assert_eq!(decoded.entries[0].transfer.as_ref().map(|t| t.amount), Some(3));
}
