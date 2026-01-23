// package: mesh
// file: mesh.proto

/* tslint:disable */
/* eslint-disable */

import * as jspb from "google-protobuf";

export class MeshMessage extends jspb.Message { 
    getPayload(): Uint8Array | string;
    getPayload_asU8(): Uint8Array;
    getPayload_asB64(): string;
    setPayload(value: Uint8Array | string): MeshMessage;

    serializeBinary(): Uint8Array;
    toObject(includeInstance?: boolean): MeshMessage.AsObject;
    static toObject(includeInstance: boolean, msg: MeshMessage): MeshMessage.AsObject;
    static extensions: {[key: number]: jspb.ExtensionFieldInfo<jspb.Message>};
    static extensionsBinary: {[key: number]: jspb.ExtensionFieldBinaryInfo<jspb.Message>};
    static serializeBinaryToWriter(message: MeshMessage, writer: jspb.BinaryWriter): void;
    static deserializeBinary(bytes: Uint8Array): MeshMessage;
    static deserializeBinaryFromReader(message: MeshMessage, reader: jspb.BinaryReader): MeshMessage;
}

export namespace MeshMessage {
    export type AsObject = {
        payload: Uint8Array | string,
    }
}
