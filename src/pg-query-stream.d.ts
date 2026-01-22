declare module "pg-query-stream" {
  import { Readable } from "stream";

  export interface QueryStreamOptions {
    rowMode?: "array" | "object";
    highWaterMark?: number;
    batchSize?: number;
  }

  export default class QueryStream extends Readable {
    constructor(
      text: string,
      values?: unknown[],
      options?: QueryStreamOptions
    );
  }
}

declare module "pg" {
  import QueryStream from "pg-query-stream";

  interface ClientBase {
    query(queryStream: QueryStream): QueryStream;
  }
}
