use super::*;

const BACKLOG: i64 = 1_300;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_backlog_closes_in_pages_and_leaves_progress_and_young_work_open() {
    let rig = rig().await;
    let started = Instant::now();
    let (stop, pool) = start(&rig.config);
    until("the event stream", async || {
        (rig.node.listeners() > 0).then_some(())
    })
    .await;
    let connection = crate::db::connect(&rig.database, false).unwrap();
    connection
        .execute(
            "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<?1+10)
             INSERT INTO blocks(id,hash,mode,status,miner_id,worker_id,height,window_end,found_at,
                                network_difficulty,round_work,fee_bps,progress)
             SELECT 100000+n,printf('%096x',100000+n),n%2,n%2,1,1,
                    CASE WHEN n>?1+5 THEN 50 ELSE 0 END,CASE WHEN n>?1+5 THEN 150 ELSE 1 END,
                    ?2,1,1,0,CASE WHEN n>?1 AND n<=?1+5 THEN 1 ELSE 0 END FROM seq",
            [BACKLOG, crate::db::int(crate::db::now_millis().into())],
        )
        .unwrap();
    connection
        .execute_batch(
            "INSERT INTO found_payload(block_id,retry_at,header,body)
             SELECT id,0,zeroblob(312),X'00' FROM blocks WHERE id>100000",
        )
        .unwrap();
    let lookups = rig.node.lookups();
    rig.node.cut(&[]);
    // The ID rotation alone closes at most one page per 30 s.
    let deadline = Duration::from_secs(75);
    loop {
        let open: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM blocks WHERE id>100000 AND id<=100000+?1 AND status<2",
                [BACKLOG],
                |r| r.get(0),
            )
            .unwrap();
        if open == 0 {
            break;
        }
        assert!(
            started.elapsed() < deadline,
            "{open} expired blocks still open"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let closed: (i64, i64, i64) = connection
        .query_row(
            "SELECT COUNT(*),SUM(b.status=3),SUM(p.block_id IS NULL) FROM blocks b
             LEFT JOIN found_payload p ON p.block_id=b.id WHERE b.id>100000 AND b.id<=100000+?1
             AND b.reason='the node does not know the block after its window closed'",
            [BACKLOG],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(closed, (BACKLOG, BACKLOG, BACKLOG));
    let kept = connection
        .prepare(
            "SELECT b.status,p.block_id IS NOT NULL FROM blocks b
             LEFT JOIN found_payload p ON p.block_id=b.id WHERE b.id>100000+?1 ORDER BY b.id",
        )
        .unwrap()
        .query_map([BACKLOG], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect::<Vec<_>>();
    assert_eq!(kept.len(), 10);
    assert!(
        kept.iter().all(|&(status, payload)| status < 2 && payload),
        "{kept:?}"
    );
    assert_eq!(
        rig.node.lookups() - lookups,
        BACKLOG as usize,
        "one lookup per expired block"
    );
    let _ = stop.send(());
    pool.await.unwrap().unwrap();
}
