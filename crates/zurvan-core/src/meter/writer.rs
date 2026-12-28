use super::{Meter, Permit, Reservation, failed};
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};
use zurvan_common::{Result, ZurvanError};

const MAX_GROUP: usize = 64;

pub(super) enum Operation {
    Admit,
    Reserve {
        wanted: i64,
        whole: bool,
    },
    Settle {
        ticket: Reservation,
        written: usize,
        up: bool,
    },
}

type Outcome = Result<Option<Reservation>>;

pub(super) struct Request {
    permit: Permit,
    operation: Operation,
    submitted: Option<Instant>,
    reply: oneshot::Sender<Outcome>,
}

pub(super) fn start() -> Result<mpsc::Sender<Request>> {
    let (sender, mut receiver) = mpsc::channel::<Request>(256);
    std::thread::Builder::new()
        .name("ledger-writer".into())
        .spawn(move || {
            while let Some(first) = receiver.blocking_recv() {
                let meter = first.permit.meter.clone();
                let mut requests = Vec::with_capacity(MAX_GROUP);
                requests.push(first);
                match meter.commit_group(&mut requests, &mut receiver) {
                    Ok(results) => {
                        for (request, outcome) in requests.into_iter().zip(results) {
                            let _ = request.reply.send(outcome);
                        }
                    }
                    Err(error) => {
                        for request in requests {
                            let _ = request
                                .reply
                                .send(Err(ZurvanError::Other(error.to_string())));
                        }
                    }
                }
            }
        })
        .map_err(failed)?;
    Ok(sender)
}

impl Meter {
    fn commit_group(
        &self,
        requests: &mut Vec<Request>,
        receiver: &mut mpsc::Receiver<Request>,
    ) -> Result<Vec<Outcome>> {
        let lock = self.profile.start();
        let mut db = self.db.lock().map_err(failed)?;
        self.profile.record("lock", lock);
        while requests.len() < MAX_GROUP {
            let Ok(next) = receiver.try_recv() else { break };
            requests.push(next);
        }
        let begin = self.profile.start();
        let mut tx = db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(failed)?;
        self.profile.record("begin", begin);
        let sql = self.profile.start();
        let mut outcomes = Vec::with_capacity(requests.len());
        for request in requests {
            self.profile.record("queue_to_sql", request.submitted);
            let savepoint = tx.savepoint().map_err(failed)?;
            let result = match &request.operation {
                Operation::Admit | Operation::Reserve { .. } if request.reply.is_closed() => {
                    Err(ZurvanError::Cancelled)
                }
                Operation::Admit => request.permit.admit_sync(&savepoint).map(|()| None),
                Operation::Reserve { wanted, whole } => request
                    .permit
                    .reserve_sync(&savepoint, *wanted, *whole)
                    .map(Some),
                Operation::Settle {
                    ticket,
                    written,
                    up,
                } => request
                    .permit
                    .settle_sync(&savepoint, ticket, *written, *up)
                    .map(|()| None),
            };
            if result.is_ok() {
                savepoint.commit().map_err(failed)?;
            } else {
                savepoint.finish().map_err(failed)?;
            }
            outcomes.push(result);
        }
        self.profile.record("sql", sql);
        let commit = self.profile.start();
        tx.commit().map_err(failed)?;
        self.profile.record("commit", commit);
        Ok(outcomes)
    }
}

impl Permit {
    pub(super) async fn submit(&self, operation: Operation) -> Outcome {
        let (reply, result) = oneshot::channel();
        let submitted = self.meter.profile.start();
        let phase = match &operation {
            Operation::Admit => "admission",
            Operation::Reserve { .. } => "reserve",
            Operation::Settle { .. } => "settle",
        };
        let request = Request {
            permit: self.clone(),
            operation,
            submitted,
            reply,
        };
        let writer = &self.meter.writer;
        if matches!(request.operation, Operation::Settle { .. }) {
            match writer.try_send(request) {
                Ok(()) => (),
                Err(mpsc::error::TrySendError::Full(request)) => {
                    let sender = writer.clone();
                    tokio::spawn(async move { sender.send(request).await.map_err(failed) })
                        .await
                        .map_err(failed)??;
                }
                Err(err) => return Err(failed(err)),
            }
        } else {
            writer.send(request).await.map_err(failed)?;
        }
        let outcome = result.await.map_err(failed)?;
        self.meter.profile.record(phase, submitted);
        outcome
    }
}
