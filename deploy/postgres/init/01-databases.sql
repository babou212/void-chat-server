-- One database per service that has one (spec, "Data"). Runs once, when the volume is first created.
-- edge, gateway, fanout, presence, voice and search have no database. messaging's shard databases
-- (messaging_shard_{n}) are added with VOID-046.
CREATE DATABASE canary;
CREATE DATABASE identity;
CREATE DATABASE "user";
CREATE DATABASE guild;
CREATE DATABASE messaging;
CREATE DATABASE media;
CREATE DATABASE notification;
CREATE DATABASE moderation;
CREATE DATABASE apps;
