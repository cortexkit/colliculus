//! An attempt that stores a file after its job has ended and before it is stopped.

use super::*;

const HOUR_MS: u64 = 3_600_000;

#[tokio::test]
async fn a_file_stored_while_the_job_was_being_ended_expires_with_it() {
    for (path, ended_at) in [("cancel", 0), ("deadline", 10), ("lapse", 1_000)] {
        let engine = Arc::new(ScriptedEngine::new());
        engine.script_engine("fixture-model", Script::new(vec![ScriptStep::Pause]));
        let fixture = Fixture::new(engine, "fixture", false, Config::default()).await;
        fixture.peer.set_admission_ttl_ms(1_000);
        fixture.peer.refuse_renewals(true);
        // Stands in for the attempt: its file comes right after the job has let
        // go of all it had.
        fixture
            .store
            .lock()
            .unwrap()
            .connection()
            .execute_batch(
                "CREATE TRIGGER late_file AFTER UPDATE OF objects_ended ON jobs
                 WHEN NEW.objects_ended=1
                 BEGIN
                     INSERT INTO object_ids VALUES ('late-file','alice','committed',0);
                     INSERT INTO object_values VALUES ('late-file','{}',0,0,NULL);
                     INSERT INTO object_job_references VALUES ('late-file',NEW.id,NULL);
                 END;",
            )
            .unwrap();
        let mut request = request();
        request.deadline_ms = (path == "deadline").then_some(10);
        let jobs = &fixture.services.jobs;
        let id = jobs.submit("alice", request).await.unwrap().job_id;
        fixture.settle().await;
        assert_eq!(fixture.status(&id).await.status, JobStatus::Running);

        match path {
            "cancel" => {
                jobs.cancel("alice", CancelRequest::new(id.clone()))
                    .await
                    .unwrap();
            }
            "deadline" => fixture.advance_jobs(10).await,
            _ => {
                for now in [500, 1_000] {
                    fixture.peer.advance_clock(500);
                    fixture.services.routing.fire_timer(now).await.unwrap();
                }
            }
        }
        let status = fixture.status(&id).await.status;
        assert!(
            matches!(status, JobStatus::Cancelled | JobStatus::Failed),
            "{path}"
        );
        assert_eq!(
            fixture.services.objects.next_timer_ms().await.unwrap(),
            Some(ended_at + HOUR_MS),
            "{path}"
        );
        fixture.services.jobs.shutdown().await.unwrap();
    }
}
