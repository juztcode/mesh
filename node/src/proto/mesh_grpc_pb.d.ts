// package: mesh
// file: mesh.proto

/* tslint:disable */
/* eslint-disable */

import * as grpc from "@grpc/grpc-js";
import * as mesh_pb from "./mesh_pb";

interface IMeshServiceService extends grpc.ServiceDefinition<grpc.UntypedServiceImplementation> {
    send: IMeshServiceService_ISend;
    unary: IMeshServiceService_IUnary;
}

interface IMeshServiceService_ISend extends grpc.MethodDefinition<mesh_pb.MeshMessage, mesh_pb.MeshMessage> {
    path: "/mesh.MeshService/Send";
    requestStream: true;
    responseStream: true;
    requestSerialize: grpc.serialize<mesh_pb.MeshMessage>;
    requestDeserialize: grpc.deserialize<mesh_pb.MeshMessage>;
    responseSerialize: grpc.serialize<mesh_pb.MeshMessage>;
    responseDeserialize: grpc.deserialize<mesh_pb.MeshMessage>;
}
interface IMeshServiceService_IUnary extends grpc.MethodDefinition<mesh_pb.MeshMessage, mesh_pb.MeshMessage> {
    path: "/mesh.MeshService/Unary";
    requestStream: false;
    responseStream: false;
    requestSerialize: grpc.serialize<mesh_pb.MeshMessage>;
    requestDeserialize: grpc.deserialize<mesh_pb.MeshMessage>;
    responseSerialize: grpc.serialize<mesh_pb.MeshMessage>;
    responseDeserialize: grpc.deserialize<mesh_pb.MeshMessage>;
}

export const MeshServiceService: IMeshServiceService;

export interface IMeshServiceServer {
    send: grpc.handleBidiStreamingCall<mesh_pb.MeshMessage, mesh_pb.MeshMessage>;
    unary: grpc.handleUnaryCall<mesh_pb.MeshMessage, mesh_pb.MeshMessage>;
}

export interface IMeshServiceClient {
    send(): grpc.ClientDuplexStream<mesh_pb.MeshMessage, mesh_pb.MeshMessage>;
    send(options: Partial<grpc.CallOptions>): grpc.ClientDuplexStream<mesh_pb.MeshMessage, mesh_pb.MeshMessage>;
    send(metadata: grpc.Metadata, options?: Partial<grpc.CallOptions>): grpc.ClientDuplexStream<mesh_pb.MeshMessage, mesh_pb.MeshMessage>;
    unary(request: mesh_pb.MeshMessage, callback: (error: grpc.ServiceError | null, response: mesh_pb.MeshMessage) => void): grpc.ClientUnaryCall;
    unary(request: mesh_pb.MeshMessage, metadata: grpc.Metadata, callback: (error: grpc.ServiceError | null, response: mesh_pb.MeshMessage) => void): grpc.ClientUnaryCall;
    unary(request: mesh_pb.MeshMessage, metadata: grpc.Metadata, options: Partial<grpc.CallOptions>, callback: (error: grpc.ServiceError | null, response: mesh_pb.MeshMessage) => void): grpc.ClientUnaryCall;
}

export class MeshServiceClient extends grpc.Client implements IMeshServiceClient {
    constructor(address: string, credentials: grpc.ChannelCredentials, options?: object);
    public send(options?: Partial<grpc.CallOptions>): grpc.ClientDuplexStream<mesh_pb.MeshMessage, mesh_pb.MeshMessage>;
    public send(metadata?: grpc.Metadata, options?: Partial<grpc.CallOptions>): grpc.ClientDuplexStream<mesh_pb.MeshMessage, mesh_pb.MeshMessage>;
    public unary(request: mesh_pb.MeshMessage, callback: (error: grpc.ServiceError | null, response: mesh_pb.MeshMessage) => void): grpc.ClientUnaryCall;
    public unary(request: mesh_pb.MeshMessage, metadata: grpc.Metadata, callback: (error: grpc.ServiceError | null, response: mesh_pb.MeshMessage) => void): grpc.ClientUnaryCall;
    public unary(request: mesh_pb.MeshMessage, metadata: grpc.Metadata, options: Partial<grpc.CallOptions>, callback: (error: grpc.ServiceError | null, response: mesh_pb.MeshMessage) => void): grpc.ClientUnaryCall;
}
