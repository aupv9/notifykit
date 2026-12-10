//! OpenAPI schemas for the id types, whose rules live in their validation.

use utoipa::{
    PartialSchema, ToSchema,
    openapi::{KnownFormat, ObjectBuilder, RefOr, Schema, SchemaFormat, Type},
};

use crate::{Cursor, EventType, NotificationId, TenantId, UserId};

fn identifier(description: &str, max: usize, pattern: &str, example: &str) -> RefOr<Schema> {
    ObjectBuilder::new()
        .schema_type(Type::String)
        .description(Some(description))
        .min_length(Some(1))
        .max_length(Some(max))
        .pattern(Some(pattern))
        .examples([example])
        .into()
}

impl PartialSchema for TenantId {
    fn schema() -> RefOr<Schema> {
        identifier(
            "An isolated tenant. Letters, digits, `-`, `_`, `.`, `@`.",
            Self::MAX_LEN,
            "^[A-Za-z0-9._@-]+$",
            "company-001",
        )
    }
}
impl ToSchema for TenantId {}

impl PartialSchema for UserId {
    fn schema() -> RefOr<Schema> {
        identifier(
            "A user within a tenant. Letters, digits, `-`, `_`, `.`, `@`.",
            Self::MAX_LEN,
            "^[A-Za-z0-9._@-]+$",
            "user-123",
        )
    }
}
impl ToSchema for UserId {}

impl PartialSchema for EventType {
    fn schema() -> RefOr<Schema> {
        identifier(
            "The application's name for the event; also the SSE `event:`. Letters, digits, `-`, `_`, `.`.",
            Self::MAX_LEN,
            "^[A-Za-z0-9._-]+$",
            "ORDER_COMPLETED",
        )
    }
}
impl ToSchema for EventType {}

impl PartialSchema for NotificationId {
    fn schema() -> RefOr<Schema> {
        ObjectBuilder::new()
            .schema_type(Type::String)
            .format(Some(SchemaFormat::KnownFormat(KnownFormat::Uuid)))
            .description(Some(
                "A notification's id (UUIDv7: ids sort by creation time).",
            ))
            .examples(["01a25b52-3268-74d8-942e-228378295473"])
            .into()
    }
}
impl ToSchema for NotificationId {}

impl PartialSchema for Cursor {
    fn schema() -> RefOr<Schema> {
        ObjectBuilder::new()
            .schema_type(Type::String)
            .pattern(Some("^[0-9]+$"))
            .description(Some(
                "A durable notification's position in its tenant's stream. Opaque: compare only \
                 for equality, and never across tenants.",
            ))
            .examples(["1796828441733436"])
            .into()
    }
}
impl ToSchema for Cursor {}
