// GENERATED CODE -- DO NOT EDIT!

'use strict';
var grpc = require('@grpc/grpc-js');
var mesh_pb = require('./mesh_pb.js');

function serialize_mesh_MeshMessage(arg) {
  if (!(arg instanceof mesh_pb.MeshMessage)) {
    throw new Error('Expected argument of type mesh.MeshMessage');
  }
  return Buffer.from(arg.serializeBinary());
}

function deserialize_mesh_MeshMessage(buffer_arg) {
  return mesh_pb.MeshMessage.deserializeBinary(new Uint8Array(buffer_arg));
}


var MeshServiceService = exports.MeshServiceService = {
  // Bidirectional streaming for channels
send: {
    path: '/mesh.MeshService/Send',
    requestStream: true,
    responseStream: true,
    requestType: mesh_pb.MeshMessage,
    responseType: mesh_pb.MeshMessage,
    requestSerialize: serialize_mesh_MeshMessage,
    requestDeserialize: deserialize_mesh_MeshMessage,
    responseSerialize: serialize_mesh_MeshMessage,
    responseDeserialize: deserialize_mesh_MeshMessage,
  },
  // Unary request/reply
unary: {
    path: '/mesh.MeshService/Unary',
    requestStream: false,
    responseStream: false,
    requestType: mesh_pb.MeshMessage,
    responseType: mesh_pb.MeshMessage,
    requestSerialize: serialize_mesh_MeshMessage,
    requestDeserialize: deserialize_mesh_MeshMessage,
    responseSerialize: serialize_mesh_MeshMessage,
    responseDeserialize: deserialize_mesh_MeshMessage,
  },
};

exports.MeshServiceClient = grpc.makeGenericClientConstructor(MeshServiceService, 'MeshService');
