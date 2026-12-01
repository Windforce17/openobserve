// Copyright 2026 OpenObserve Inc.
// SPDX-License-Identifier: AGPL-3.0-only

//! Finish first-encoded leaves without changing BtrBlocks or dictionary probes.

use async_trait::async_trait;
use futures::StreamExt;
use vortex::{
    array::VortexSessionExecute,
    compressor::BtrBlocksCompressorBuilder,
    error::VortexResult,
    layout::{
        LayoutRef, LayoutStrategy, LayoutWriterContext,
        segments::SegmentSinkRef,
        sequence::{
            SendableSequentialStream, SequencePointer, SequentialStreamAdapter, SequentialStreamExt,
        },
    },
    session::VortexSession,
};

#[derive(Default)]
pub(crate) struct DocsFinishStrategy;

#[async_trait]
impl LayoutStrategy for DocsFinishStrategy {
    async fn write_stream(
        &self,
        ctx: LayoutWriterContext,
        segment_sink: SegmentSinkRef,
        stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &VortexSession,
    ) -> VortexResult<LayoutRef> {
        let dtype = stream.dtype().clone();
        let cpu_session = session.clone();
        let budget = crate::merge_budget::shared()?;
        let stream = stream.then(move |item| {
            let session = cpu_session.clone();
            async move {
                let (id, array) = item?;
                if !array.dtype().is_utf8() && !array.dtype().is_binary() {
                    return Ok((id, array));
                }
                let bytes = crate::docs_compression::scratch_bytes(
                    array.dtype(),
                    array.len() as u64,
                    array.nbytes(),
                );
                let permit = budget.acquire(bytes).await?;
                let handle = crate::cpu_executor::shared_vortex_execution_handle()
                    .map_err(|e| vortex::error::vortex_err!("{e}"))?;
                let array = handle
                    .spawn_cpu(move || {
                        let _permit = permit;
                        let mut exec = session.create_execution_ctx();
                        let compressor = BtrBlocksCompressorBuilder::from_session(&session)
                            .with_compact()
                            .build();
                        crate::docs_compression::finish_strings(array, &compressor, &mut exec)
                    })
                    .await?;
                Ok((id, array))
            }
        });
        crate::flat::BufferBoundedFlatStrategy::default()
            .write_stream(
                ctx,
                segment_sink,
                SequentialStreamAdapter::new(dtype, stream).sendable(),
                eof,
                session,
            )
            .await
    }
}
