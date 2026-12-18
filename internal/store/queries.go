package store

const getActor = `SELECT * FROM actors WHERE tenant_id = $1 AND actor_uid = $2`
const listActors = `SELECT * FROM actors WHERE tenant_id = $1 ORDER BY created_at, actor_uid`
const actorCleanupComplete = `SELECT NOT EXISTS (SELECT 1 FROM sandbox_handles WHERE tenant_id=$1 AND actor_uid=$2)
 AND NOT EXISTS (SELECT 1 FROM manifests WHERE tenant_id=$1 AND actor_uid=$2 AND state <> 'GC_DONE')`
const lockActor = getActor + ` FOR NO KEY UPDATE`
const getForkGroup = `SELECT * FROM fork_groups WHERE tenant_id = $1 AND fork_group_id = $2`
const getManifest = `SELECT * FROM manifests WHERE tenant_id = $1 AND manifest_id = $2`
const getWorker = `SELECT * FROM workers WHERE worker_id = $1`
const listLiveWorkers = `SELECT * FROM workers WHERE state <> 'LOST' AND lease_expires_at > clock_timestamp() ORDER BY worker_id`
const markExpiredWorkersLost = `UPDATE workers SET state='LOST', updated_at=clock_timestamp() WHERE state <> 'LOST' AND lease_expires_at <= clock_timestamp()`
const upsertWorker = `INSERT INTO workers (worker_id, endpoint, incarnation, runtime_fingerprint, state, capabilities, last_seen_at, lease_expires_at)
 VALUES ($1,$2,$3,$4,$5,COALESCE($6,'{}'::jsonb),$7,$8)
 ON CONFLICT (worker_id) DO UPDATE SET endpoint=EXCLUDED.endpoint, incarnation=EXCLUDED.incarnation,
 runtime_fingerprint=EXCLUDED.runtime_fingerprint, state=EXCLUDED.state, capabilities=EXCLUDED.capabilities,
 last_seen_at=EXCLUDED.last_seen_at, lease_expires_at=EXCLUDED.lease_expires_at, updated_at=clock_timestamp()`
const upsertSandboxHandle = `INSERT INTO sandbox_handles
 (tenant_id,actor_uid,worker_id,worker_incarnation,epoch,operation_id,container_id,init_pid,workspace_path,uds_path,egress_admin_url,observed_state,observed_at,last_error)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
 ON CONFLICT (tenant_id,actor_uid) DO UPDATE SET worker_id=EXCLUDED.worker_id, worker_incarnation=EXCLUDED.worker_incarnation,
 epoch=EXCLUDED.epoch, operation_id=EXCLUDED.operation_id, container_id=EXCLUDED.container_id, init_pid=EXCLUDED.init_pid,
 workspace_path=EXCLUDED.workspace_path, uds_path=EXCLUDED.uds_path, egress_admin_url=EXCLUDED.egress_admin_url,
 observed_state=EXCLUDED.observed_state, observed_at=EXCLUDED.observed_at, last_error=EXCLUDED.last_error`
const getSandboxHandle = `SELECT * FROM sandbox_handles WHERE tenant_id=$1 AND actor_uid=$2`
const deleteSandboxHandle = `DELETE FROM sandbox_handles WHERE tenant_id=$1 AND actor_uid=$2`
const markManifestUploaded = `UPDATE manifests SET remote_bucket=$3, remote_key=$4, remote_etag=$5, remote_bundle_uri=$6,
 remote_bundle_sha256=$7, uploaded_at=clock_timestamp(), size_bytes=$8
 WHERE tenant_id=$1 AND manifest_id=$2`
const acquireRestoreLease = `UPDATE manifests SET restore_lease_until=clock_timestamp()+$3::bigint * interval '1 microsecond'
 WHERE tenant_id=$1 AND manifest_id=$2 AND state='COMMITTED'
 AND (restore_lease_until IS NULL OR restore_lease_until <= clock_timestamp())`
const releaseRestoreLease = `UPDATE manifests SET restore_lease_until=NULL WHERE tenant_id=$1 AND manifest_id=$2`
const sweepExpiredPreparing = `UPDATE manifests SET state='GC_PENDING', gc_eligible_at=clock_timestamp()
 WHERE state='PREPARING' AND prepare_expires_at + $1::bigint * interval '1 microsecond' <= clock_timestamp()`
const sweepUnreferencedCommitted = `UPDATE manifests m SET state='GC_PENDING', gc_eligible_at=clock_timestamp()
 WHERE m.state='COMMITTED'
 AND (m.restore_lease_until IS NULL OR m.restore_lease_until <= clock_timestamp())
 AND ` + unreferenced
const countInProgressOpaque = `SELECT count(*) FROM intents WHERE tenant_id=$1 AND actor_uid=$2 AND first_epoch=$3
 AND side_effect_class='OPAQUE' AND status IN ('IN_PROGRESS','AMBIGUOUS_HALT')`
const bumpActorEpochAndState = `UPDATE actors SET epoch=epoch+1, state=$4, updated_at=clock_timestamp()
 WHERE tenant_id=$1 AND actor_uid=$2 AND epoch=$3 RETURNING epoch`
const touchActorActivity = `UPDATE actors SET last_active_at=clock_timestamp(), updated_at=clock_timestamp() WHERE tenant_id=$1 AND actor_uid=$2`
const listActorsForReconcile = `SELECT * FROM actors WHERE state <> 'TERMINATED' OR EXISTS (SELECT 1 FROM sandbox_handles h WHERE h.tenant_id=actors.tenant_id AND h.actor_uid=actors.actor_uid) ORDER BY updated_at, tenant_id, actor_uid LIMIT $1`
const tryActorAdvisoryLock = `SELECT pg_try_advisory_xact_lock(hashtext($1 || '/' || $2))`

const insertActor = `INSERT INTO actors
 (tenant_id,actor_uid,lineage_root_id,routing_id,fork_group_id,branch_index,state,epoch,
 owner_worker_id,lease_expires_at,state_deadline_at,active_manifest_id,last_event_seq,
 checkpoint_seq,runtime_fingerprint,primary_backend,dirty_mem_mb)
 VALUES ($1,$2,$3,$4,$5,$6,$7,COALESCE(NULLIF($8::bigint,0),1),$9,$10,$11,$12,$13,$14,$15,$16,$17)`

const insertGroup = `INSERT INTO fork_groups
 (tenant_id,fork_group_id,lineage_root_id,parent_actor_uid,primary_backend,branch_count,epoch,deadline_at)
 SELECT $1,$2,$3,$4,$5,$6,COALESCE(NULLIF($7::bigint,0),1),$8
 FROM actors WHERE tenant_id=$1 AND actor_uid=$4 AND lineage_root_id=$3 AND fork_group_id IS NULL`

const promoteGroup = `UPDATE fork_groups
 SET winner_branch_id = $3,
 epoch = CASE WHEN winner_branch_id IS NULL THEN epoch + 1 ELSE epoch END,
 decided_at = COALESCE(decided_at, clock_timestamp())
 WHERE tenant_id = $1 AND fork_group_id = $2
 AND (winner_branch_id IS NULL OR winner_branch_id = $3)
 AND (winner_branch_id = $3 OR deadline_at > clock_timestamp())
 AND EXISTS (SELECT 1 FROM actors WHERE tenant_id=$1 AND fork_group_id=$2 AND actor_uid=$3)
 RETURNING epoch, winner_branch_id`
const promotionFailure = `SELECT COALESCE(winner_branch_id <> $3,false), deadline_at <= clock_timestamp()
 FROM fork_groups WHERE tenant_id=$1 AND fork_group_id=$2`
const drainLosers = `UPDATE actors SET epoch = epoch + 1, state = 'DRAINING', updated_at = clock_timestamp()
 WHERE tenant_id = $1 AND fork_group_id = $2 AND actor_uid <> $3 AND state <> 'DRAINING' RETURNING actor_uid`

const lockCommittedManifest = `SELECT depth FROM manifests WHERE tenant_id=$1 AND manifest_id=$2
 AND state='COMMITTED' FOR SHARE`
const lockManifest = `SELECT * FROM manifests WHERE tenant_id=$1 AND manifest_id=$2 FOR NO KEY UPDATE`
const startSnapshot = `UPDATE actors SET state='SNAP_PREPARING',updated_at=clock_timestamp()
 WHERE tenant_id=$1 AND actor_uid=$2`
const updateActorState = `UPDATE actors SET state=$3,
 active_manifest_id=CASE WHEN $3='TERMINATED' THEN NULL ELSE active_manifest_id END,
 updated_at=clock_timestamp()
 WHERE tenant_id=$1 AND actor_uid=$2`
const insertManifest = `INSERT INTO manifests
 (tenant_id,manifest_id,actor_uid,epoch,checkpoint_seq,parent_manifest_id,depth,tier,state,
 btrfs_subvol_path,checkpoint_path,snapshot_uri,runtime_fingerprint,size_bytes,prepare_expires_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'PREPARING',$9,$10,$11,$12,$13,$14)`
const publishSnapshot = `UPDATE manifests SET state='COMMITTED',snapshot_sha256=$3,workspace_hash=$4,
 size_bytes=$5,committed_at=clock_timestamp() WHERE tenant_id=$1 AND manifest_id=$2`
const installSnapshot = `UPDATE actors SET active_manifest_id=$3,state=$5,
 last_event_seq=GREATEST(last_event_seq,$4),checkpoint_seq=$4,updated_at=clock_timestamp()
 WHERE tenant_id=$1 AND actor_uid=$2`

const branchLost = `SELECT COALESCE(winner_branch_id<>$3,false) FROM fork_groups WHERE tenant_id=$1 AND fork_group_id=$2`
const insertIntent = `INSERT INTO intents
 (tenant_id,idem_key,actor_uid,branch_id,fork_group_id,logical_step_seq,first_epoch,side_effect_class,
 phase,method,host,path_prefix,body_sha256,status)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,'IN_PROGRESS')
 ON CONFLICT (tenant_id, idem_key) DO NOTHING`
const lockIntent = `SELECT * FROM intents WHERE tenant_id=$1 AND idem_key=$2 FOR NO KEY UPDATE`
const haltIntent = `UPDATE intents SET status='AMBIGUOUS_HALT',updated_at=clock_timestamp()
 WHERE tenant_id=$1 AND idem_key=$2 AND side_effect_class='OPAQUE' AND status IN ('IN_PROGRESS','AMBIGUOUS_HALT')`
const completeIntent = `UPDATE intents SET status='COMPLETED',response_status=$3,response_digest=$4,
 response_body=$5,updated_at=clock_timestamp() WHERE tenant_id=$1 AND idem_key=$2
 AND (status='IN_PROGRESS' OR (status='COMPLETED' AND response_status=$3 AND response_digest=$4 AND response_body IS NOT DISTINCT FROM $5))`

const unreferenced = `NOT EXISTS (SELECT 1 FROM actors a WHERE a.tenant_id=m.tenant_id AND a.active_manifest_id=m.manifest_id)
 AND NOT EXISTS (SELECT 1 FROM manifests child WHERE child.tenant_id=m.tenant_id
 AND child.parent_manifest_id=m.manifest_id AND child.state<>'GC_DONE')`
const markGCPending = `UPDATE manifests m SET state='GC_PENDING'
 WHERE tenant_id=$1 AND manifest_id=$2 AND state<>'GC_DONE'
 AND (state<>'PREPARING' OR prepare_expires_at<=clock_timestamp()) AND ` + unreferenced + ` RETURNING m.*`
const claimLeaves = `SELECT m.* FROM manifests m WHERE state='GC_PENDING' AND ` + unreferenced +
	` AND (m.gc_eligible_at IS NULL OR m.gc_eligible_at <= clock_timestamp())
 AND (m.restore_lease_until IS NULL OR m.restore_lease_until <= clock_timestamp())
 ORDER BY depth DESC, created_at ASC LIMIT $1 FOR UPDATE SKIP LOCKED`
const finishGC = `UPDATE manifests m SET state='GC_DONE' WHERE tenant_id=$1 AND manifest_id=$2
 AND state IN ('GC_PENDING','GC_DONE') AND ` + unreferenced

const advanceSeq = `UPDATE actors SET last_event_seq=$3,updated_at=clock_timestamp()
 WHERE tenant_id=$1 AND actor_uid=$2 AND last_event_seq<$3`
const insertEvent = `INSERT INTO events (tenant_id,actor_uid,seq,epoch,trace_id,component,event_kind,payload,digest)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`

// Audit records have seq=0; resume replay in append order after the last logical event.
const listEvents = `SELECT * FROM events WHERE tenant_id=$1 AND actor_uid=$2 AND event_id > COALESCE((
 SELECT event_id FROM events WHERE tenant_id=$1 AND actor_uid=$2 AND seq>0 AND seq<=$3
 ORDER BY seq DESC LIMIT 1),0)
 ORDER BY event_id LIMIT $4`
