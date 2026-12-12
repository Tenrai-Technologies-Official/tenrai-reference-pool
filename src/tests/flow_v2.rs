//! A V2 miner over post-quantum TLS on the same pool and fake node as the V1 flow.

use super::*;
use crate::stratum::{
    protocol::{BlockSubmission, ClientMessage, JobNotice, ServerMessage},
    v2::{self, ClientCodec, ClientEvent},
};
use futures_util::{SinkExt, StreamExt};
use tokio_rustls::{
    TlsConnector,
    client::TlsStream,
    rustls::{
        ClientConfig, RootCertStore,
        crypto::aws_lc_rs::{default_provider, kx_group::X25519MLKEM768},
        pki_types::ServerName,
        version::TLS13,
    },
};
use tokio_util::codec::Framed;

struct V2Miner {
    wire: Framed<TlsStream<TcpStream>, ClientCodec>,
    prefix: Vec<u8>,
    job: Option<JobNotice>,
    next_id: u64,
}

impl V2Miner {
    async fn connect(port: u16, roots: RootCertStore) -> Self {
        let mut provider = default_provider();
        provider.kx_groups = vec![X25519MLKEM768];
        let mut config = ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![v2::ALPN.to_vec()];
        let connector = TlsConnector::from(Arc::new(config));
        let started = Instant::now();
        let stream = loop {
            let attempt = async {
                let socket = TcpStream::connect(("127.0.0.1", port)).await?;
                connector
                    .connect(ServerName::try_from("localhost").unwrap(), socket)
                    .await
            };
            match attempt.await {
                Ok(stream) => break stream,
                Err(_) if started.elapsed() < WAIT => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(error) => panic!("no V2 handshake on {port}: {error}"),
            }
        };
        Self {
            wire: Framed::new(stream, ClientCodec::default()),
            prefix: Vec::new(),
            job: None,
            next_id: 3,
        }
    }

    async fn event(&mut self) -> ClientEvent {
        let event = tokio::time::timeout(WAIT, self.wire.next())
            .await
            .expect("the pool answers")
            .expect("the pool keeps the connection")
            .unwrap();
        if let ClientEvent::Message(ServerMessage::Notify(job)) = &event {
            self.job = Some(job.clone());
        }
        event
    }

    async fn answer(&mut self, id: u64) -> Result<Value, (i64, String)> {
        loop {
            if let ClientEvent::Message(ServerMessage::Response {
                id: answered,
                outcome,
            }) = self.event().await
                && answered == json!(id)
            {
                return outcome;
            }
        }
    }

    async fn login(&mut self, login: &str) -> Value {
        let requests = [
            ClientMessage::Subscribe {
                pow_algorithm_id: crate::pow::tenq::ALGORITHM_ID,
                spec_revision: crate::pow::tenq::SPEC_REVISION,
                id: json!(1),
                agent: "flow-v2/1".into(),
                tag: "flow".into(),
            },
            ClientMessage::Authorize {
                id: json!(2),
                login: login.into(),
                password: "x".into(),
            },
        ];
        for request in requests {
            self.wire.send(request).await.unwrap();
        }
        let subscribed = self.answer(1).await.unwrap();
        assert_eq!(
            subscribed["pow_algorithm_id"],
            crate::pow::tenq::ALGORITHM_ID
        );
        assert_eq!(subscribed["spec_revision"], crate::pow::tenq::SPEC_REVISION);
        assert_eq!(subscribed["chain_id"], CHAIN.to_hex());
        self.prefix = hex::decode(subscribed["nonce_prefix"].as_str().unwrap()).unwrap();
        assert_eq!(self.answer(2).await, Ok(json!(true)));
        while self.job.is_none() {
            self.event().await;
        }
        subscribed
    }

    fn nonce(&self, counter: u64) -> [u8; 32] {
        let mut nonce = [0_u8; 32];
        nonce[..8].copy_from_slice(&counter.to_le_bytes());
        nonce[32 - self.prefix.len()..].copy_from_slice(&self.prefix);
        nonce
    }

    async fn mine_block(&mut self) -> Hash384 {
        let hasher = hasher();
        for counter in 0.. {
            let job = self.job.clone().unwrap();
            let mut header: [u8; HEADER_BYTES] =
                hex::decode(&job.header).unwrap().try_into().unwrap();
            let nonce = self.nonce(counter);
            header[248..280].copy_from_slice(&nonce);
            let value = hasher.evaluate(&preimage(&header)).unwrap();
            let target: [u8; 32] = hex::decode(&job.target).unwrap().try_into().unwrap();
            let share: [u8; 32] = hex::decode(&job.share_target).unwrap().try_into().unwrap();
            if !meets(&value, &share) {
                continue;
            }
            let id = self.next_id;
            self.next_id += 1;
            let submit = ClientMessage::Submit {
                id: json!(id),
                job_id: job.job_id.clone(),
                nonce: hex::encode(nonce),
            };
            self.wire.send(submit).await.unwrap();
            assert_eq!(self.answer(id).await, Ok(json!(true)));
            if meets(&value, &target) {
                return block_id(&header);
            }
        }
        unreachable!()
    }
}

async fn text(url: String) -> Option<String> {
    let client = crate::tls::http_client(Duration::from_secs(5)).unwrap();
    client.get(url).send().await.ok()?.text().await.ok()
}

async fn rig_v2() -> (Rig, u16, RootCertStore, PathBuf) {
    let dir = temp_path("v2-tls");
    std::fs::create_dir_all(&dir).unwrap();
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let (cert, key) = (dir.join("pool.crt"), dir.join("pool.key"));
    std::fs::write(&cert, certified.cert.pem()).unwrap();
    std::fs::write(&key, certified.key_pair.serialize_pem()).unwrap();
    let v2_port = free_port();
    let rig = rig_with(&[
        "--pplns-listen-v2-tls".into(),
        format!("127.0.0.1:{v2_port}"),
        "--tls-cert".into(),
        cert.to_str().unwrap().into(),
        "--tls-key".into(),
        key.to_str().unwrap().into(),
    ])
    .await;
    let mut roots = RootCertStore::empty();
    roots.add(certified.cert.der().clone()).unwrap();
    (rig, v2_port, roots, dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_v2_miner_mines_over_hybrid_tls_and_is_asked_back_on_stop() {
    let (rig, v2_port, roots, dir) = rig_v2().await;
    let (stop, pool) = start(&rig.config);
    let miner = address(7);

    let mut v2 = V2Miner::connect(v2_port, roots).await;
    let subscribed = v2.login(&format!("{miner}.rig2")).await;
    assert_eq!(subscribed["protocol"], v2::PROTOCOL);
    assert_eq!(subscribed["pool_address"], address(POOL));
    until("the event stream", async || {
        (rig.node.listeners() > 0).then_some(())
    })
    .await;
    let block = v2.mine_block().await;
    until("the candidate", async || {
        rig.node.candidates().contains(&block).then_some(())
    })
    .await;

    let web = rig.config.web.unwrap();
    let view = until("the V2 worker", async || {
        let view = miner_view(&rig.config, &miner).await?;
        (view["workers"][0]["protocol"] == "v2").then_some(view)
    })
    .await;
    assert_eq!(view["workers"][0]["name"], "rig2");
    let summary = get_json(format!("http://{web}/api/v1/pool")).await.unwrap();
    let ports = summary["ports"].as_array().unwrap();
    assert!(
        ports
            .iter()
            .any(|port| port["protocol"] == "v2" && port["port"] == v2_port)
    );
    assert_eq!(summary["protocols"][1]["protocol"], "v2");
    assert_eq!(summary["protocols"][1]["connections"], 1);
    let metrics = text(format!("http://{web}/metrics")).await.unwrap();
    assert!(
        metrics.contains("tenrai_pool_connections{protocol=\"v2\"} 1"),
        "{metrics}"
    );
    assert!(
        metrics.contains("tenrai_pool_connections{protocol=\"v1\"} 0"),
        "{metrics}"
    );
    assert!(
        !metrics
            .contains("tenrai_pool_protocol_shares_total{protocol=\"v2\",result=\"accepted\"} 0")
    );

    let _ = stop.send(());
    let reconnect = loop {
        match v2.event().await {
            ClientEvent::Reconnect { host, port } => break (host, port),
            ClientEvent::Message(_) => {}
            ClientEvent::Standby { .. } => panic!("a miner that did not opt in got a standby job"),
        }
    };
    assert_eq!(reconnect, (String::new(), 0));
    pool.await.unwrap().unwrap();
    cleanup_v2(&rig, &dir);
}

fn cleanup_v2(rig: &Rig, dir: &std::path::Path) {
    let _ = std::fs::remove_dir_all(dir);
    for suffix in ["", "-wal", "-shm"] {
        let mut name = rig.database.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(name));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_v2_block_only_hit_is_relayed_with_the_negotiated_share_target() {
    let (mut rig, v2_port, roots, dir) = rig_v2().await;
    rig.config.vardiff.allow_above_network = true;
    rig.config.vardiff.start = 1_000_000;
    let (stop, pool) = start(&rig.config);
    let mut miner = V2Miner::connect(v2_port, roots).await;
    miner.login(&format!("{}.strict", address(9))).await;
    let job = miner.job.clone().unwrap();
    let (nonce, block) =
        strict_target_proof(&serde_json::to_value(&job).unwrap(), &miner.prefix, true);
    miner
        .wire
        .send(ClientMessage::Submit {
            id: json!(3),
            job_id: job.job_id,
            nonce: hex::encode(nonce),
        })
        .await
        .unwrap();
    assert_eq!(miner.answer(3).await, Ok(json!(true)));
    until("the V2 block-only candidate", async || {
        rig.node.candidates().contains(&block).then_some(())
    })
    .await;
    stop.send(()).unwrap();
    pool.await.unwrap().unwrap();
    cleanup_v2(&rig, &dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v2_prepares_the_next_job_and_accepts_both_blocks_in_order() {
    let (rig, v2_port, roots, dir) = rig_v2().await;
    let (stop, pool) = start(&rig.config);
    let mut miner = V2Miner::connect(v2_port, roots).await;
    let subscribed = miner.login(&format!("{}.v2", address(8))).await;
    assert_eq!(subscribed["standby_v2"], true);
    assert_eq!(subscribed["standby_window"], 6);
    assert_eq!(subscribed["standby_batch_v2"], true);
    miner
        .wire
        .send(ClientMessage::EnableStandby {
            id: json!(3),
            window: Some(2),
            batch: true,
        })
        .await
        .unwrap();
    assert_eq!(miner.answer(3).await, Ok(json!(true)));
    let active = miner.job.clone().unwrap();

    let mut header: [u8; HEADER_BYTES] = hex::decode(&active.header).unwrap().try_into().unwrap();
    let target: [u8; 32] = hex::decode(&active.target).unwrap().try_into().unwrap();
    let share: [u8; 32] = hex::decode(&active.share_target)
        .unwrap()
        .try_into()
        .unwrap();
    let hasher = hasher();
    let nonce = (1_000_000..)
        .map(|counter| miner.nonce(counter))
        .find(|nonce| {
            header[248..280].copy_from_slice(nonce);
            let value = hasher.evaluate(&preimage(&header)).unwrap();
            meets(&value, &share) && !meets(&value, &target)
        })
        .unwrap();
    miner
        .wire
        .send(ClientMessage::Submit {
            id: json!(4),
            job_id: active.job_id.clone(),
            nonce: hex::encode(nonce),
        })
        .await
        .unwrap();

    let mut share_accepted = false;
    let mut successor = None;
    while !share_accepted || successor.is_none() {
        match miner.event().await {
            ClientEvent::Message(ServerMessage::Response { id, outcome }) if id == json!(4) => {
                assert_eq!(outcome, Ok(json!(true)));
                share_accepted = true;
            }
            ClientEvent::Standby {
                replaces,
                job,
                batchable,
            } if replaces == active.job_id => {
                assert!(batchable && job.single_block);
                assert_eq!(job.registration_height, active.registration_height);
                successor = Some(job);
            }
            _ => {}
        }
    }
    assert!(rig.node.candidates().is_empty());
    let successor = successor.unwrap();
    let (first_nonce, first) =
        block_proof(&serde_json::to_value(&active).unwrap(), &miner.prefix, 0);
    let (second_nonce, second) =
        block_proof(&serde_json::to_value(&successor).unwrap(), &miner.prefix, 0);
    assert_ne!(first, second);

    miner
        .wire
        .send(ClientMessage::SubmitBatch(vec![
            BlockSubmission {
                id: json!(5),
                job_id: active.job_id,
                nonce: hex::encode(first_nonce),
            },
            BlockSubmission {
                id: json!(6),
                job_id: successor.job_id,
                nonce: hex::encode(second_nonce),
            },
        ]))
        .await
        .unwrap();
    assert_eq!(miner.answer(5).await, Ok(json!(true)));
    assert_eq!(miner.answer(6).await, Ok(json!(true)));
    until("both V2 blocks", async || {
        let candidates = rig.node.candidates();
        (candidates.contains(&first) && candidates.contains(&second)).then_some(())
    })
    .await;
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
    cleanup_v2(&rig, &dir);
}
