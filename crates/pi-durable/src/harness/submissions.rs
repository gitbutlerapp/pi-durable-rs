//! Port of packages/durable/src/harness/submissions.ts at upstream 0b251093e. Task durable-harness-tasks: replace this stub.

// skeleton: filled by durable-harness-tasks
//
// Not declared yet: `Submissions::new(session, now, queue_modes, resume, telemetry)`, which takes the Session core's
// `SessionImpl` (durable-session-core).
#![allow(unused_variables)]

use std::sync::Arc;

use chord::context::Context;
use pi_js::AbortReason;
use pi_telemetry::TelemetrySpan;
use serde::{Deserialize, Serialize};

use crate::harness::inbox::QueueModes;
use crate::harness::types::{
    AbortSubmissionResult, SettledSubmissionRecord, Submission, SubmissionAbortResult,
    SubmissionDraft,
};
use crate::types::{ConversationId, SubmissionId, SubmissionRecord, Tx};

/// `Admission.status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AdmissionStatus {
    Queued,
    Placed,
    Done,
}

/// What `admitSubmission()` admitted: the submission and where it went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Admission {
    pub id: SubmissionId,
    pub status: AdmissionStatus,
}

/// Admission, waits, and withdrawal of the durable submissions of one Harness.
pub struct Submissions {}

impl Submissions {
    /// Admit a submission in one commit; see `admit_submission()`.
    pub async fn submit(
        self: &Arc<Self>,
        conversation_id: ConversationId,
        draft: SubmissionDraft,
        context: &Context,
    ) -> Result<Arc<dyn Submission>, AbortReason> {
        todo!()
    }

    /// Admit a submission inside the caller's commit `tx`, with the rules of `submit()`. The admission is stored or
    /// lost with that commit. It must come before the commit's first table write, another admission's included.
    pub async fn admit(
        &self,
        tx: &dyn Tx,
        conversation_id: ConversationId,
        draft: SubmissionDraft,
    ) -> Result<SubmissionId, AbortReason> {
        todo!()
    }

    pub async fn get(
        self: &Arc<Self>,
        id: SubmissionId,
        context: &Context,
    ) -> Result<Option<Arc<dyn Submission>>, AbortReason> {
        todo!()
    }

    pub async fn status(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> Result<SubmissionRecord, AbortReason> {
        todo!()
    }

    pub async fn wait(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> Result<SettledSubmissionRecord, AbortReason> {
        todo!()
    }

    /// Withdraw a queued submission; `not_found` for an unknown one or one of another conversation than
    /// `conversation_id`.
    pub async fn abort(
        &self,
        id: SubmissionId,
        context: &Context,
        conversation_id: Option<ConversationId>,
    ) -> Result<AbortSubmissionResult, AbortReason> {
        todo!()
    }
}

/// The `Submission` handle `Submissions` returns.
pub struct SubmissionHandle {
    pub id: SubmissionId,
    pub submissions: Arc<Submissions>,
}

#[async_trait::async_trait]
impl Submission for SubmissionHandle {
    fn id(&self) -> SubmissionId {
        self.id
    }

    async fn status(&self, context: &Context) -> Result<SubmissionRecord, AbortReason> {
        todo!()
    }

    async fn wait(&self, context: &Context) -> Result<SettledSubmissionRecord, AbortReason> {
        todo!()
    }

    async fn abort(&self, context: &Context) -> Result<SubmissionAbortResult, AbortReason> {
        todo!()
    }
}

/// Admit a submission inside a commit (spec §6); both `Conversation.submit()` forms and conversation-owned
/// compactions share it. See upstream for the rules by submission type and conversation state.
pub async fn admit_submission(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    draft: &SubmissionDraft,
    now: f64,
    queue_modes: QueueModes,
    span: Option<&dyn TelemetrySpan>,
) -> Result<Admission, AbortReason> {
    todo!()
}
