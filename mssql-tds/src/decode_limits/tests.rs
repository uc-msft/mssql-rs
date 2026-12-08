// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use super::*;
use crate::connection::client_context::ClientContext;
use crate::connection::execution_context::ExecutionContext;
use crate::connection::tds_client::{ResultSet, TdsClient};
use crate::connection::transport::any_transport::AnyTransport;
use crate::connection::transport::network_transport::NetworkTransport;
use crate::connection::transport::tds_transport::TdsTransport;
use crate::datatypes::decoder::{GenericDecoder, SqlTypeDecode};
use crate::datatypes::row_writer::DefaultRowWriter;
use crate::datatypes::sqldatatypes::{PartialLengthType, TypeInfo, TypeInfoVariant};
use crate::handler::handler_factory::create_test_negotiated_settings_internal;
use crate::io::token_stream::ParserContext;
use crate::message::messages::PacketType;
use crate::query::metadata::ColumnMetadata;
use crate::test_packet_support::{
    TestPacketBuilder, create_network_transport_with_chunked_data,
    create_network_transport_with_live_peer_capturing_writes,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    static LARGEST_ALLOCATION: Cell<Option<usize>> = const { Cell::new(None) };
}

struct MeasuringAllocator;

fn record_allocation(bytes: usize) {
    let _ = LARGEST_ALLOCATION.try_with(|largest| {
        if let Some(previous) = largest.get() {
            largest.set(Some(previous.max(bytes)));
        }
    });
}

// SAFETY: all allocation operations delegate unchanged to System. The observer
// uses const-initialized thread-local Cells and cannot allocate recursively.
unsafe impl GlobalAlloc for MeasuringAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_allocation(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_allocation(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record_allocation(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: MeasuringAllocator = MeasuringAllocator;

struct AllocationMeasurement;
impl AllocationMeasurement {
    fn begin() -> Self {
        LARGEST_ALLOCATION.set(Some(0));
        Self
    }
    fn largest(&self) -> usize {
        LARGEST_ALLOCATION.get().unwrap()
    }
}
impl Drop for AllocationMeasurement {
    fn drop(&mut self) {
        LARGEST_ALLOCATION.set(None);
    }
}

fn limits(column: usize) -> DecodeLimits {
    DecodeLimits {
        max_response_bytes: 2_162_688,
        max_column_bytes: column,
    }
}

fn metadata(kind: TdsDataType, plp: bool) -> ColumnMetadata {
    let type_info = if plp {
        let plp_kind = match kind {
            TdsDataType::BigVarBinary => PartialLengthType::BigVarBinary,
            TdsDataType::NVarChar => PartialLengthType::NVarChar,
            TdsDataType::Xml => PartialLengthType::Xml,
            TdsDataType::Json => PartialLengthType::Json,
            TdsDataType::Udt => PartialLengthType::Udt,
            _ => panic!("unsupported fixture"),
        };
        TypeInfo {
            tds_type: kind,
            length: 0xffff,
            type_info_variant: TypeInfoVariant::PartialLen(
                plp_kind,
                Some(0xffff),
                None,
                None,
                None,
            ),
        }
    } else if matches!(
        kind,
        TdsDataType::Text | TdsDataType::NText | TdsDataType::BigVarChar | TdsDataType::NVarChar
    ) {
        TypeInfo::var_len_string(
            kind,
            100,
            Some(crate::token::tokens::SqlCollation {
                info: 0x409,
                lcid_language_id: 0x409,
                col_flags: 0,
                sort_id: 0,
            }),
        )
        .unwrap()
    } else {
        TypeInfo::var_len(kind, 100).unwrap()
    };
    ColumnMetadata {
        user_type: 0,
        flags: 0,
        data_type: kind,
        type_info,
        column_name: String::new(),
        multi_part_name: None,
        crypto_metadata: None,
    }
}

fn transport(
    payload: &[u8],
    configured: Option<DecodeLimits>,
    fragment: usize,
) -> NetworkTransport {
    let packet = TestPacketBuilder::new(PacketType::TabularResult)
        .append_bytes(payload)
        .build();
    let mut transport = create_network_transport_with_chunked_data(&packet, fragment);
    transport.set_decode_limits(configured);
    transport
}

fn plp(known: bool, chunks: &[&[u8]]) -> Vec<u8> {
    let length = if known {
        chunks.iter().map(|chunk| chunk.len() as u64).sum()
    } else {
        u64::MAX - 1
    };
    let mut wire = length.to_le_bytes().to_vec();
    for chunk in chunks {
        wire.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
        wire.extend_from_slice(chunk);
    }
    wire.extend_from_slice(&0u32.to_le_bytes());
    wire
}

fn assert_limit(error: Error, kind: DecodeLimitKind) {
    assert!(
        matches!(error, Error::DecodeLimitExceeded { kind: actual, .. } if actual == kind),
        "{error:?}"
    );
}

#[tokio::test]
async fn plp_boundaries_across_known_unknown_fragmented_and_writer_paths() {
    let md = metadata(TdsDataType::BigVarBinary, true);
    for known in [false, true] {
        for fragment in [1, 4096] {
            for len in [7, 8, 9] {
                for writer_path in [false, true] {
                    let value = vec![0x41; len];
                    let wire = plp(known, &[&value[..3], &value[3..]]);
                    let mut reader = transport(&wire, Some(limits(8)), fragment);
                    let result = if writer_path {
                        GenericDecoder::default()
                            .decode_into(&mut reader, &md, 0, &mut DefaultRowWriter::new(1))
                            .await
                    } else {
                        GenericDecoder::default()
                            .decode(&mut reader, &md)
                            .await
                            .map(|_| ())
                    };
                    if len <= 8 {
                        result.unwrap();
                    } else {
                        assert_limit(result.unwrap_err(), DecodeLimitKind::Column);
                        assert!(reader.connection_known_dead());
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn oversized_plp_rejects_before_allocation_or_payload_read() {
    for kind in [
        TdsDataType::BigVarBinary,
        TdsDataType::NVarChar,
        TdsDataType::Xml,
        TdsDataType::Json,
        TdsDataType::Udt,
    ] {
        for known in [false, true] {
            let mut wire = if known {
                (8u64 * 1024 * 1024).to_le_bytes().to_vec()
            } else {
                (u64::MAX - 1).to_le_bytes().to_vec()
            };
            if !known {
                wire.extend_from_slice(&(8u32 * 1024 * 1024).to_le_bytes());
            }
            let mut reader = transport(&wire, Some(limits(2_162_688)), 1);
            let md = metadata(kind, true);
            let measurement = AllocationMeasurement::begin();
            let error = GenericDecoder::default()
                .decode(&mut reader, &md)
                .await
                .unwrap_err();
            assert_limit(error, DecodeLimitKind::Column);
            assert!(
                measurement.largest() < 64 * 1024,
                "allocated {} bytes",
                measurement.largest()
            );
            assert!(reader.connection_known_dead());
        }
    }
}

#[tokio::test]
async fn unknown_plp_accumulation_rejects_before_reserving_the_next_chunk() {
    let mut wire = plp(false, &[b"abcd"]);
    wire.truncate(wire.len() - 4);
    wire.extend_from_slice(&(8u32 * 1024 * 1024).to_le_bytes());
    let mut reader = transport(&wire, Some(limits(2_162_688)), 1);
    let measurement = AllocationMeasurement::begin();
    let error = GenericDecoder::default()
        .decode(&mut reader, &metadata(TdsDataType::BigVarBinary, true))
        .await
        .unwrap_err();
    assert_limit(error, DecodeLimitKind::Column);
    assert!(measurement.largest() < 64 * 1024);
}

#[tokio::test]
async fn unicode_allowance_counts_bytes_not_characters() {
    // U+0800 is two UTF-16 wire bytes but three UTF-8 bytes.
    let wire = plp(true, &[&[0, 8]]);
    for cap in [2, 3, 4] {
        let mut reader = transport(&wire, Some(limits(cap)), 1);
        let result = GenericDecoder::default()
            .decode(&mut reader, &metadata(TdsDataType::NVarChar, true))
            .await;
        if cap < 3 {
            assert_limit(result.unwrap_err(), DecodeLimitKind::Column);
        } else {
            result.unwrap();
        }
    }
}

#[tokio::test]
async fn legacy_lobs_are_checked_before_allocating() {
    for kind in [TdsDataType::Image, TdsDataType::Text, TdsDataType::NText] {
        let mut wire = vec![1, 0];
        wire.extend_from_slice(&[0; 8]);
        wire.extend_from_slice(&(8u32 * 1024 * 1024).to_le_bytes());
        let mut reader = transport(&wire, Some(limits(2_162_688)), 1);
        let measurement = AllocationMeasurement::begin();
        let error = GenericDecoder::default()
            .decode(&mut reader, &metadata(kind, false))
            .await
            .unwrap_err();
        assert_limit(error, DecodeLimitKind::Column);
        assert!(measurement.largest() < 64 * 1024);
    }
}

#[tokio::test]
async fn oversized_metadata_is_rejected_before_reserving_columns() {
    let mut reader = transport(&[0x81, 0xfe, 0xff], Some(limits(usize::MAX)), 1);
    let measurement = AllocationMeasurement::begin();
    let error = reader
        .receive_token(&ParserContext::default(), None, None)
        .await
        .unwrap_err();
    assert_limit(error, DecodeLimitKind::Response);
    assert!(measurement.largest() < 64 * 1024);
    assert!(reader.connection_known_dead());
}

#[tokio::test]
async fn response_budget_exact_boundary_and_failed_reset_are_sticky() {
    for cap in [31, 32, 33] {
        // 8-byte length + 4-byte chunk header + 8 payload + 4-byte terminator
        // plus the 8-byte value reservation.
        let mut reader = transport(
            &plp(true, &[b"abcdefgh"]),
            Some(DecodeLimits {
                max_response_bytes: cap,
                max_column_bytes: 8,
            }),
            1,
        );
        let result = GenericDecoder::default()
            .decode(&mut reader, &metadata(TdsDataType::BigVarBinary, true))
            .await;
        if cap < 32 {
            assert_limit(result.unwrap_err(), DecodeLimitKind::Response);
            reader.begin_decode_response();
            assert_limit(
                reader.read_byte().await.unwrap_err(),
                DecodeLimitKind::Response,
            );
        } else {
            result.unwrap();
        }
    }
}

fn binary_result(value: &[u8], more: bool) -> Vec<u8> {
    let mut wire = vec![0x81, 1, 0, 0, 0, 0, 0, 0, 0, 0xa5, 0xff, 0xff, 0];
    wire.push(0xd1);
    wire.extend_from_slice(&plp(true, &[value]));
    wire.push(0xfd);
    wire.extend_from_slice(&(u16::from(more)).to_le_bytes());
    wire.extend_from_slice(&[0; 10]);
    wire
}

fn client(response: &[u8], configured: Option<DecodeLimits>) -> TdsClient {
    let packet = TestPacketBuilder::new(PacketType::TabularResult)
        .append_bytes(response)
        .build();
    let (transport, _) = create_network_transport_with_live_peer_capturing_writes(&packet);
    let mut context = ClientContext::with_data_source("tcp:localhost,1433");
    context.connect_retry_count = 0;
    context.decode_limits = configured.map(Box::new);
    TdsClient::new(
        AnyTransport::network(transport),
        create_test_negotiated_settings_internal(),
        ExecutionContext::new(),
        context,
        Vec::new(),
    )
}

#[tokio::test]
async fn client_limit_during_read_and_unread_result_drain_retires_connection() {
    for drain in [false, true] {
        let mut client = client(&binary_result(b"oversized", false), Some(limits(8)));
        client.execute("SELECT value".into(), ()).await.unwrap();
        let error = if drain {
            client.close_query().await.unwrap_err()
        } else {
            client.next_row().await.unwrap_err()
        };
        assert_limit(error, DecodeLimitKind::Column);
        assert!(client.is_connection_dead());
        assert!(client.execute("SELECT 1".into(), ()).await.is_err());
    }
}

#[tokio::test]
async fn budget_covers_all_result_sets_including_drains() {
    let mut response = binary_result(b"abcd", true);
    response.extend(binary_result(b"efgh", false));
    // Two metadata allocations alone exceed this; the first result fits.
    let cap = size_of::<ColumnMetadata>() + 100;
    for drain in [false, true] {
        let mut client = client(
            &response,
            Some(DecodeLimits {
                max_response_bytes: cap,
                max_column_bytes: 8,
            }),
        );
        client
            .execute("SELECT 1; SELECT 2".into(), ())
            .await
            .unwrap();
        let error = if drain {
            client.close_query().await.unwrap_err()
        } else {
            client.next_row().await.unwrap();
            client.advance().await.unwrap_err()
        };
        assert_limit(error, DecodeLimitKind::Response);
        assert!(client.is_connection_dead());
    }
}

#[tokio::test]
async fn completed_response_can_be_reused_with_a_fresh_budget() {
    let response = binary_result(b"abcd", false);
    let packet = TestPacketBuilder::new(PacketType::TabularResult)
        .append_bytes(&response)
        .build();
    let mut packets = packet.clone();
    packets.extend(packet);
    let (transport, _) = create_network_transport_with_live_peer_capturing_writes(&packets);
    let mut context = ClientContext::with_data_source("tcp:localhost,1433");
    context.decode_limits = Some(Box::new(DecodeLimits {
        max_response_bytes: size_of::<ColumnMetadata>() + 200,
        max_column_bytes: 4,
    }));
    let mut client = TdsClient::new(
        AnyTransport::network(transport),
        create_test_negotiated_settings_internal(),
        ExecutionContext::new(),
        context,
        Vec::new(),
    );
    for _ in 0..2 {
        client.execute("SELECT value".into(), ()).await.unwrap();
        assert!(client.next_row().await.unwrap().is_some());
        client.close_query().await.unwrap();
        assert!(!client.is_connection_dead());
    }
}

#[tokio::test]
async fn unconfigured_decoding_preserves_existing_values() {
    let value = vec![b'x'; 200];
    let mut client = client(&binary_result(&value, false), None);
    client.execute("SELECT value".into(), ()).await.unwrap();
    assert!(client.next_row().await.unwrap().is_some());
    client.close_query().await.unwrap();
    assert!(!client.is_connection_dead());
}

#[tokio::test]
async fn aggregate_limit_rejects_before_allocating_an_individually_permitted_value() {
    for known in [false, true] {
        let mut wire = if known {
            8_000_000u64.to_le_bytes().to_vec()
        } else {
            (u64::MAX - 1).to_le_bytes().to_vec()
        };
        if !known {
            wire.extend_from_slice(&8_000_000u32.to_le_bytes());
        }
        let mut reader = transport(&wire, Some(limits(usize::MAX)), 1);
        let measurement = AllocationMeasurement::begin();
        let error = GenericDecoder::default()
            .decode(&mut reader, &metadata(TdsDataType::BigVarBinary, true))
            .await
            .unwrap_err();
        assert_limit(error, DecodeLimitKind::Response);
        assert!(measurement.largest() < 64 * 1024);
    }
}

#[tokio::test]
async fn unknown_unicode_chunk_boundaries_do_not_change_the_limit() {
    for chunks in [vec![vec![0, 8]], vec![vec![0], vec![8]]] {
        let refs: Vec<_> = chunks.iter().map(Vec::as_slice).collect();
        for cap in [2, 3] {
            let mut reader = transport(&plp(false, &refs), Some(limits(cap)), 1);
            let result = GenericDecoder::default()
                .decode(&mut reader, &metadata(TdsDataType::NVarChar, true))
                .await;
            if cap == 2 {
                assert_limit(result.unwrap_err(), DecodeLimitKind::Column);
            } else {
                result.unwrap();
            }
        }
    }
}

#[tokio::test]
async fn legacy_and_short_values_obey_expanded_boundaries_including_writer_fallbacks() {
    for kind in [
        TdsDataType::Image,
        TdsDataType::Text,
        TdsDataType::NText,
        TdsDataType::BigVarBinary,
        TdsDataType::BigVarChar,
        TdsDataType::NVarChar,
    ] {
        let value = if matches!(kind, TdsDataType::NText | TdsDataType::NVarChar) {
            &[0, 8][..]
        } else {
            b"ab"
        };
        let reservation = match kind {
            TdsDataType::Text | TdsDataType::BigVarChar => 6,
            TdsDataType::NText | TdsDataType::NVarChar => 3,
            _ => 2,
        };
        let mut wire = if matches!(
            kind,
            TdsDataType::Image | TdsDataType::Text | TdsDataType::NText
        ) {
            let mut wire = vec![1, 0];
            wire.extend_from_slice(&[0; 8]);
            wire.extend_from_slice(&(value.len() as u32).to_le_bytes());
            wire
        } else {
            (value.len() as u16).to_le_bytes().to_vec()
        };
        wire.extend_from_slice(value);
        for cap in [reservation - 1, reservation, reservation + 1] {
            for writer in [false, true] {
                let mut reader = transport(&wire, Some(limits(cap)), 1);
                let md = metadata(kind, false);
                let result = if writer {
                    GenericDecoder::default()
                        .decode_into(&mut reader, &md, 0, &mut DefaultRowWriter::new(1))
                        .await
                } else {
                    GenericDecoder::default()
                        .decode(&mut reader, &md)
                        .await
                        .map(|_| ())
                };
                if cap < reservation {
                    assert_limit(result.unwrap_err(), DecodeLimitKind::Column);
                } else {
                    result.unwrap();
                }
            }
        }
    }
}

#[tokio::test]
async fn variant_and_return_value_fallbacks_are_bounded() {
    // sql_variant(binary): length, base type, property length, max length, value.
    let variant = [6, 0, 0, 0, 0xad, 2, 2, 0, 1, 2];
    for cap in [1, 2] {
        let mut reader = transport(&variant, Some(limits(cap)), 1);
        let result = GenericDecoder::default()
            .decode(&mut reader, &metadata(TdsDataType::SsVariant, false))
            .await;
        if cap == 1 {
            assert_limit(result.unwrap_err(), DecodeLimitKind::Column);
        } else {
            result.unwrap();
        }
    }
    let mut wire = vec![0xac, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0xa5, 0xff, 0xff];
    wire.extend_from_slice(&8_000_000u64.to_le_bytes());
    let mut reader = transport(&wire, Some(limits(1024)), 1);
    let measurement = AllocationMeasurement::begin();
    assert_limit(
        reader
            .receive_token(&ParserContext::default(), None, None)
            .await
            .unwrap_err(),
        DecodeLimitKind::Column,
    );
    assert!(measurement.largest() < 64 * 1024);
    assert!(reader.connection_known_dead());
}

#[tokio::test]
async fn float16_vector_expansion_is_reserved_before_decoding() {
    let mut md = metadata(TdsDataType::BigVarBinary, false);
    md.data_type = TdsDataType::Vector;
    md.type_info = TypeInfo::var_len_scale(TdsDataType::Vector, 10, 1).unwrap();
    // One f16 element (1.0), exposed as f32 by SqlVector.
    let wire = [10, 0, 0xa9, 1, 1, 0, 1, 0, 0, 0, 0, 0x3c];
    for cap in [3, 4] {
        let mut reader = transport(&wire, Some(limits(cap)), 1);
        let result = GenericDecoder::default().decode(&mut reader, &md).await;
        if cap == 3 {
            assert_limit(result.unwrap_err(), DecodeLimitKind::Column);
        } else {
            assert!(matches!(
                result.unwrap(),
                crate::datatypes::column_values::ColumnValues::Vector(_)
            ));
        }
    }
}

#[tokio::test]
async fn metadata_strings_and_control_payloads_reject_before_allocation() {
    let mut reader = transport(
        &[],
        Some(DecodeLimits {
            max_response_bytes: 32,
            max_column_bytes: 32,
        }),
        1,
    );
    let measurement = AllocationMeasurement::begin();
    assert_limit(
        reader
            .read_unicode_with_byte_length(8_000_000)
            .await
            .unwrap_err(),
        DecodeLimitKind::Response,
    );
    assert!(measurement.largest() < 64 * 1024);
    drop(measurement);
    // SSPI's ushort blob length is checked before allocating/reading the body.
    let mut reader = transport(
        &[0xed, 0xff, 0xff],
        Some(DecodeLimits {
            max_response_bytes: 1024,
            max_column_bytes: 1024,
        }),
        1,
    );
    let measurement = AllocationMeasurement::begin();
    assert_limit(
        reader
            .receive_token(&ParserContext::default(), None, None)
            .await
            .unwrap_err(),
        DecodeLimitKind::Response,
    );
    assert!(measurement.largest() < 64 * 1024);
}

#[tokio::test]
async fn pull_cursor_and_pool_reset_cannot_bypass_a_limit() {
    for known in [false, true] {
        let mut response = binary_result(b"abcd", false);
        if !known {
            response[14..22].copy_from_slice(&(u64::MAX - 1).to_le_bytes());
        }
        let mut client = client(&response, Some(limits(3)));
        client.execute("SELECT value".into(), ()).await.unwrap();
        assert!(client.next_row_cursor().await.unwrap());
        let error = if known {
            client.read_row_column(0).await.unwrap_err()
        } else {
            client.read_row_column(0).await.unwrap();
            client.read_active_plp_chunk(&mut [0; 8]).await.unwrap_err()
        };
        assert_limit(error, DecodeLimitKind::Column);
        client.prepare_reset_connection(false);
        assert!(client.is_connection_dead());
        assert!(client.execute("SELECT 1".into(), ()).await.is_err());
    }
}

#[tokio::test]
async fn busy_request_does_not_reset_the_existing_response_budget() {
    let mut response = binary_result(b"abcd", true);
    response.extend(binary_result(b"efgh", false));
    let mut client = client(
        &response,
        Some(DecodeLimits {
            max_response_bytes: size_of::<ColumnMetadata>() + 200,
            max_column_bytes: 4,
        }),
    );
    client
        .execute("SELECT 1; SELECT 2".into(), ())
        .await
        .unwrap();
    assert!(client.execute("SELECT 3".into(), ()).await.is_err());
    assert_limit(
        client.close_query().await.unwrap_err(),
        DecodeLimitKind::Response,
    );
    assert!(client.is_connection_dead());
}

#[tokio::test]
async fn decryption_expansion_is_checked_before_invoking_the_decryptor() {
    use crate::datatypes::column_values::ColumnValues;
    use crate::query::metadata::CryptoMetadata;
    use crate::security::cell_decryptor::CellDecryptor;
    #[derive(Debug)]
    struct MustNotDecrypt;
    impl CellDecryptor for MustNotDecrypt {
        fn decrypt(&self, _: &CryptoMetadata, _: &[u8]) -> TdsResult<ColumnValues> {
            panic!("decryption must not run after the plaintext reservation exceeds its limit")
        }
    }
    let mut md = metadata(TdsDataType::BigVarBinary, true);
    md.crypto_metadata = Some(CryptoMetadata {
        cek_table_ordinal: 0,
        base_data_type: TdsDataType::NVarChar,
        base_type_info: metadata(TdsDataType::NVarChar, false).type_info,
        cipher_algorithm_id: 2,
        cipher_algorithm_name: None,
        encryption_type: 1,
        normalization_rule_version: 1,
    });
    let mut reader = transport(&plp(true, &[b"abcdefgh"]), Some(limits(8)), 1);
    let decryptor: std::sync::Arc<dyn CellDecryptor> = std::sync::Arc::new(MustNotDecrypt);
    let error = crate::datatypes::decoder::decrypt_encrypted_column(
        &GenericDecoder::default(),
        &mut reader,
        &md,
        &decryptor,
    )
    .await
    .unwrap_err();
    assert_limit(error, DecodeLimitKind::Column);
    assert!(reader.connection_known_dead());
}

#[tokio::test]
async fn unicode_odd_tail_reserves_the_actual_replacement_bytes() {
    use crate::datatypes::column_values::ColumnValues;
    for chunks in [vec![vec![0x41]], vec![vec![0x41], vec![0, 0x41]]] {
        let expected = if chunks.len() == 1 {
            "\u{fffd}"
        } else {
            "A\u{fffd}"
        };
        let raw_len: usize = chunks.iter().map(Vec::len).sum();
        let reservation = raw_len.div_ceil(2) * 3;
        let refs: Vec<_> = chunks.iter().map(Vec::as_slice).collect();
        for known in [false, true] {
            for cap in [reservation - 1, reservation] {
                let mut reader = transport(&plp(known, &refs), Some(limits(cap)), 1);
                let result = GenericDecoder::default()
                    .decode(&mut reader, &metadata(TdsDataType::NVarChar, true))
                    .await;
                if cap < reservation {
                    assert_limit(result.unwrap_err(), DecodeLimitKind::Column);
                } else {
                    let ColumnValues::String(value) = result.unwrap() else {
                        panic!("expected SQL string")
                    };
                    assert_eq!(value.to_utf8_string(), expected);
                    assert!(value.to_utf8_string().len() <= cap);
                }
            }
        }
    }
}

#[tokio::test]
async fn zero_is_a_real_limit_but_null_and_empty_cells_need_no_reservation() {
    let md = metadata(TdsDataType::BigVarBinary, true);
    for wire in [
        u64::MAX.to_le_bytes().to_vec(),
        plp(true, &[]),
        plp(false, &[]),
    ] {
        let mut reader = transport(&wire, Some(limits(0)), 1);
        GenericDecoder::default()
            .decode(&mut reader, &md)
            .await
            .unwrap();
    }
    let mut reader = transport(&plp(true, &[b"x"]), Some(limits(0)), 1);
    assert_limit(
        GenericDecoder::default()
            .decode(&mut reader, &md)
            .await
            .unwrap_err(),
        DecodeLimitKind::Column,
    );
    let mut reader = transport(
        &[],
        Some(DecodeLimits {
            max_response_bytes: 0,
            max_column_bytes: 0,
        }),
        1,
    );
    assert_limit(
        reader.read_byte().await.unwrap_err(),
        DecodeLimitKind::Response,
    );
}

#[tokio::test]
async fn cancellation_drain_preserves_the_limit_error_and_retires_connection() {
    let mut client = client(&binary_result(b"oversized", false), Some(limits(8)));
    client.execute("SELECT value".into(), ()).await.unwrap();
    assert_limit(
        client.cancel_query(1).await.unwrap_err(),
        DecodeLimitKind::Column,
    );
    assert!(client.is_connection_dead());
}

#[tokio::test]
async fn public_query_aggregate_boundary_across_many_tds_packets() {
    let cap = 2_162_688;
    let value = vec![b'x'; (cap - 16) / 2];
    let wire = plp(true, &[&value]);
    let mut packets = Vec::new();
    let mut chunks = wire.chunks(4088).peekable();
    while let Some(chunk) = chunks.next() {
        let mut packet = TestPacketBuilder::new(PacketType::TabularResult);
        packet.append_bytes(chunk);
        if chunks.peek().is_some() {
            packet.continuation();
        }
        packets.extend(packet.build());
    }
    for aggregate in [cap - 1, cap, cap + 1] {
        let mut reader = create_network_transport_with_chunked_data(&packets, 4096);
        reader.set_decode_limits(Some(DecodeLimits {
            max_response_bytes: aggregate,
            max_column_bytes: value.len(),
        }));
        let result = GenericDecoder::default()
            .decode(&mut reader, &metadata(TdsDataType::BigVarBinary, true))
            .await;
        if aggregate < cap {
            assert_limit(result.unwrap_err(), DecodeLimitKind::Response);
        } else {
            let crate::datatypes::column_values::ColumnValues::Bytes(decoded) = result.unwrap()
            else {
                panic!("expected binary value")
            };
            assert_eq!(decoded, value);
        }
    }
}

#[tokio::test]
async fn per_cell_limit_resets_without_resetting_the_response() {
    let mut wire = plp(true, &[b"abcd"]);
    wire.extend(plp(true, &[b"efgh"]));
    for cap in [47, 48] {
        let mut reader = transport(
            &wire,
            Some(DecodeLimits {
                max_response_bytes: cap,
                max_column_bytes: 4,
            }),
            1,
        );
        let md = metadata(TdsDataType::BigVarBinary, true);
        GenericDecoder::default()
            .decode(&mut reader, &md)
            .await
            .unwrap();
        let result = GenericDecoder::default().decode(&mut reader, &md).await;
        if cap == 47 {
            assert_limit(result.unwrap_err(), DecodeLimitKind::Response);
        } else {
            result.unwrap();
        }
    }
}
