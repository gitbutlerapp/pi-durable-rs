//! Run ends: the commit that ends a run notes how it ended, and once that commit is published the Harness hands the
//! end to the `onRunEnd` hooks of the extensions its conversation selected. Nothing is stored for it: the call is made
//! by the process that published the commit, or by none.

use std::sync::{Arc, Weak};

use futures::FutureExt;
use futures::future::BoxFuture;
use pi_durable_rs_ai::models::Models;
use pi_durable_rs_chord::context::{Context, with_abort_signal, without_abort_signal};
use pi_durable_rs_chord::watch::PlainError;
use pi_durable_rs_js::{AbortController, AbortReason};

use crate::documents::AnyDocToken;
use crate::harness::agent::{AGENT_DOC, agent_hooks, select_extensions};
use crate::harness::generation::GENERATION_NAME;
use crate::harness::harness::ReportFn;
use crate::harness::types::{
    ExtensionSelection, GenerationHooks, OnRunEndHook, RegistryReader, RegistrySnapshot, RunEnd,
    RunEndApi, Settings,
};
use crate::harness::util::conversation_entries;
use crate::session::core_thread::spawn_on_core;
use crate::session::session::SessionImpl;
use crate::session::transaction::{Note, Transaction};
use crate::types::{
    ConversationId, Cursor, DocArgs, DocumentReader, EntryId, EntryQuery, EntryRecord, JsonObject,
    Page, ReportInfo, Tx,
};

/// What the Harness reads and reports through, for the hooks and their `RunEndApi`. Its documents are committed
/// document reads.
pub(crate) struct HarnessRunEnds {
    session: Arc<SessionImpl>,
    registry: Arc<dyn RegistryReader>,
    models: Arc<dyn Fn() -> Arc<dyn Models> + Send + Sync>,
    settings: Arc<dyn Fn() -> Settings + Send + Sync>,
    now: Arc<dyn Fn() -> f64 + Send + Sync>,
    report: ReportFn,
}

impl HarnessRunEnds {
    pub(crate) fn new(
        session: Arc<SessionImpl>,
        registry: Arc<dyn RegistryReader>,
        models: Arc<dyn Fn() -> Arc<dyn Models> + Send + Sync>,
        settings: Arc<dyn Fn() -> Settings + Send + Sync>,
        now: Arc<dyn Fn() -> f64 + Send + Sync>,
        report: ReportFn,
    ) -> Self {
        Self {
            session,
            registry,
            models,
            settings,
            now,
            report,
        }
    }

    /// A committed entry visible from a conversation.
    fn entry(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        let context = context.clone();
        let read = self.session.read_on_line(move |storage| {
            async move { storage.entry_in(conversation_id, id, &context).await }.boxed()
        });
        async move { Ok(read.await?.map(|stored| stored.entry)) }.boxed()
    }

    /// A page of a conversation's committed raw history.
    fn entries(
        &self,
        conversation_id: ConversationId,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
        let scan = conversation_entries(conversation_id, &query);
        let context = context.clone();
        self.session.read_on_line(move |storage| {
            async move {
                storage
                    .scan_entries(&scan, limit, cursor.as_ref(), &context)
                    .await
            }
            .boxed()
        })
    }
}

impl DocumentReader for HarnessRunEnds {
    fn snapshot(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        DocumentReader::snapshot(&*self.session, token, args, context)
    }

    fn snapshot_as_of(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        DocumentReader::snapshot_as_of(&*self.session, token, args, at, context)
    }
}

/// What the commit that ends a run notes: the end, and the conversation's stored extension selection then.
struct RunEndNote {
    conversation_id: ConversationId,
    end: RunEnd,
    extensions: Option<ExtensionSelection>,
}

/// Note in the commit that ends a run how it ended, with the extensions its conversation selects as of that commit;
/// the Harness calls their `onRunEnd` hooks once the commit is published (`follow_run_ends()`).
pub async fn note_run_end(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    end: RunEnd,
) -> Result<(), AbortReason> {
    let agent = tx
        .doc(&AGENT_DOC.erased(), DocArgs::owned(conversation_id), None)
        .await?;
    let extensions = match agent.get("extensions").map_err(AbortReason::error)? {
        Some(extensions) if !extensions.is_null() => {
            Some(pi_durable_rs_js::from_value(extensions.to_value()).map_err(AbortReason::error)?)
        }
        _ => None,
    };
    transaction(tx)?.note(Arc::new(RunEndNote {
        conversation_id,
        end,
        extensions,
    }))
}

/// The newest entry visible from `conversation_id`, the commit's own appends included (`Transaction::tail()`).
pub async fn conversation_tail(
    tx: &dyn Tx,
    conversation_id: ConversationId,
) -> Result<Option<EntryId>, AbortReason> {
    transaction(tx)?.tail(conversation_id).await
}

/// Every `Tx` a commit callback gets is its Session's `Transaction`; its internal parts are the Harness's to use.
fn transaction(tx: &dyn Tx) -> Result<&Transaction, AbortReason> {
    tx.as_any().downcast_ref::<Transaction>().ok_or_else(|| {
        AbortReason::error(PlainError {
            message: "A run ends in a Session's transaction".to_owned(),
        })
    })
}

/// Deliver run ends for the Harness behind `host`: for the ends a published commit noted, one task of the core later,
/// call the `onRunEnd` hooks of the extensions each conversation selected, resolved against the registry and settings
/// then, in extension order, each started at once and never awaited. They get `context`, the Harness's own, aborted
/// when close begins.
pub(crate) fn follow_run_ends(
    session: &SessionImpl,
    host: Weak<HarnessRunEnds>,
    context: &Context,
) -> Result<(), AbortReason> {
    let closing = AbortController::new();
    let hook_context = with_abort_signal(closing.signal(), &without_abort_signal(context));
    session.try_subscribe_close(Arc::new(move || {
        closing.abort(None);
        Ok(())
    }))?;
    session.follow_notes(Arc::new(move |notes, _context| {
        let notes: Vec<Note> = notes.to_vec();
        let host = host.clone();
        let context = hook_context.clone();
        drop(spawn_on_core(async move {
            if let Some(host) = host.upgrade() {
                deliver(&host, &notes, &context);
            }
        }));
    }))?;
    Ok(())
}

/// One `onRunEnd` hook to call for a noted run end, with its extension and the reads the hook gets.
struct HookCall {
    conversation_id: ConversationId,
    end: RunEnd,
    extension: String,
    observe: OnRunEndHook,
    api: Arc<dyn RunEndApi>,
}

/// Call the `onRunEnd` hooks of each of `notes`, as `follow_run_ends()` says. Every note's hooks are resolved before
/// any is called.
fn deliver(host: &Arc<HarnessRunEnds>, notes: &[Note], context: &Context) {
    let settings = (host.settings)();
    let snapshot = host.registry.snapshot();
    let calls: Vec<HookCall> = notes
        .iter()
        // The only notes are the Harness's own run ends (`note_run_end()`).
        .filter_map(|note| note.downcast_ref::<RunEndNote>())
        .flat_map(|note| hook_calls(host, note, &*snapshot, &settings))
        .collect();
    for call in calls {
        let HookCall {
            conversation_id,
            end,
            extension,
            observe,
            api,
        } = call;
        let report = {
            let host = host.clone();
            let context = context.clone();
            move |error: AbortReason| {
                (host.report)(
                    error,
                    ReportInfo::ExtensionError {
                        extension: Some(extension.clone()),
                        task: None,
                        conversation_id: Some(conversation_id),
                    },
                    Some(&context),
                )
            }
        };
        // Started now, in extension order. An error at once is reported at once, before anything can abort the
        // context; a later one too, except once the hook's own context aborted at close, which is the hook doing as
        // asked.
        let mut pending = observe(end, api, context.clone());
        match (&mut pending).now_or_never() {
            Some(Ok(())) => {}
            Some(Err(error)) => report(error),
            None => {
                let context = context.clone();
                drop(spawn_on_core(async move {
                    if let Err(error) = pending.await
                        && !context
                            .abort_signal()
                            .is_some_and(|signal| signal.aborted())
                    {
                        report(error);
                    }
                }));
            }
        }
    }
}

/// The `onRunEnd` hooks to call for `note`, in extension order.
fn hook_calls(
    host: &Arc<HarnessRunEnds>,
    note: &RunEndNote,
    snapshot: &dyn RegistrySnapshot,
    settings: &Settings,
) -> Vec<HookCall> {
    let extensions = select_extensions(note.extensions.as_ref(), snapshot, settings);
    let mut calls = Vec::new();
    let mut api: Option<Arc<dyn RunEndApi>> = None;
    for hook in agent_hooks(&extensions, GENERATION_NAME) {
        let Some(observe) = hook
            .handlers
            .downcast_ref::<GenerationHooks>()
            .and_then(|handlers| handlers.on_run_end.clone())
        else {
            continue;
        };
        let api = api
            .get_or_insert_with(|| {
                Arc::new(HostRunEndApi {
                    host: host.clone(),
                    conversation_id: note.conversation_id,
                })
            })
            .clone();
        calls.push(HookCall {
            conversation_id: note.conversation_id,
            end: note.end.clone(),
            extension: hook.extension,
            observe,
            api,
        });
    }
    calls
}

/// The committed reads of a conversation an `onRunEnd` hook gets.
struct HostRunEndApi {
    host: Arc<HarnessRunEnds>,
    conversation_id: ConversationId,
}

impl DocumentReader for HostRunEndApi {
    fn snapshot(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        DocumentReader::snapshot(&*self.host, token, args, context)
    }

    fn snapshot_as_of(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        DocumentReader::snapshot_as_of(&*self.host, token, args, at, context)
    }
}

impl RunEndApi for HostRunEndApi {
    fn conversation_id(&self) -> ConversationId {
        self.conversation_id
    }

    fn models(&self) -> Arc<dyn Models> {
        (self.host.models)()
    }

    fn now(&self) -> f64 {
        (self.host.now)()
    }

    fn entry(
        &self,
        id: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        self.host.entry(self.conversation_id, id, context)
    }

    fn entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
        self.host
            .entries(self.conversation_id, query, limit, cursor, context)
    }
}
