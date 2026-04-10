import { Kafka } from "kafkajs";
import avro from "avsc";
import { QdrantClient } from "@qdrant/js-client-rest";
import * as path from 'path';
import * as fs from 'fs';

const kafka = new Kafka({clientId: "rag-consumer", brokers: ["localhost:9092"]});
const qdrant = new QdrantClient({host: "localhost", port: 6333});
const consumer = kafka.consumer({groupId: "rag-group"});

const schemaPath = path.resolve(__dirname, "../schemas/document.avsc");
const type = avro.parse(fs.readFileSync(schemaPath, 'utf-8'));

const COLLECTION_NAME = 'documents';

async function generateEmbedding(text: string): Promise<number[]> {
    return Array.from({length: 128}, () => Math.random());
}

async function run(){
    //will implement soon
}