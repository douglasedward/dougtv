CREATE SCHEMA "stream_session";
--> statement-breakpoint
CREATE TABLE "stream_session"."sessions" (
	"id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
	"channel_id" uuid NOT NULL,
	"ingest_node" text NOT NULL,
	"started_at" timestamp with time zone DEFAULT now() NOT NULL,
	"ended_at" timestamp with time zone,
	"renditions" jsonb DEFAULT '[]'::jsonb NOT NULL,
	"end_reason" text
);
