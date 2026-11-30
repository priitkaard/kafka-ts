import net, { AddressInfo, Server, Socket } from 'net';
import { afterEach, describe, expect, it } from 'vitest';
import { API } from './api';
import { Cluster } from './cluster';
import { Encoder } from './utils/encoder';

const API_VERSIONS = 18;
const METADATA = 3;

const encodeFrame = (body: Encoder) => new Encoder().writeInt32(body.getBufferLength()).writeEncoder(body).value();

const apiVersionsResponse = (correlationId: number) =>
    encodeFrame(
        new Encoder()
            .writeInt32(correlationId)
            .writeInt16(0)
            .writeArray(
                [
                    { apiKey: API_VERSIONS, minVersion: 0, maxVersion: 2 },
                    { apiKey: METADATA, minVersion: 0, maxVersion: 0 },
                ],
                (encoder, version) =>
                    encoder.writeInt16(version.apiKey).writeInt16(version.minVersion).writeInt16(version.maxVersion),
            )
            .writeInt32(0),
    );

const unsupportedApiVersionsResponse = (correlationId: number) =>
    encodeFrame(
        new Encoder()
            .writeInt32(correlationId)
            .writeInt16(35)
            .writeArray([{ apiKey: API_VERSIONS, minVersion: 0, maxVersion: 2 }], (encoder, version) =>
                encoder.writeInt16(version.apiKey).writeInt16(version.minVersion).writeInt16(version.maxVersion),
            ),
    );

const metadataResponse = (correlationId: number, port: number) =>
    encodeFrame(
        new Encoder()
            .writeInt32(correlationId)
            .writeArray([{ nodeId: 1, host: '127.0.0.1', port }], (encoder, broker) =>
                encoder.writeInt32(broker.nodeId).writeString(broker.host).writeInt32(broker.port),
            )
            .writeArray([], () => {}),
    );

class FakeBroker {
    private server: Server | undefined;
    private sockets: Socket[] = [];
    private unresponsiveSockets = new Set<Socket>();
    public openSockets = new Set<Socket>();
    public port = 0;

    async start(port = 0) {
        this.server = net.createServer({ allowHalfOpen: true }, (socket) => {
            this.sockets.push(socket);
            this.openSockets.add(socket);
            socket.on('end', () => this.openSockets.delete(socket));
            socket.on('close', () => this.openSockets.delete(socket));
            socket.on('error', () => {});
            socket.on('data', (data: Buffer) => this.handleRequest(socket, data));
        });
        await new Promise<void>((resolve) => this.server!.listen(port, '127.0.0.1', resolve));
        this.port = (this.server!.address() as AddressInfo).port;
    }

    async stop() {
        this.sockets.forEach((socket) => socket.destroy());
        this.sockets = [];
        if (this.server) await new Promise((resolve) => this.server!.close(resolve));
        this.server = undefined;
    }

    stopRespondingOnOpenSockets() {
        this.openSockets.forEach((socket) => this.unresponsiveSockets.add(socket));
    }

    private handleRequest(socket: Socket, data: Buffer) {
        if (this.unresponsiveSockets.has(socket)) return;

        let offset = 0;
        while (offset + 4 <= data.length) {
            const size = data.readInt32BE(offset);
            const request = data.subarray(offset + 4, offset + 4 + size);
            offset += 4 + size;

            const apiKey = request.readInt16BE(0);
            const apiVersion = request.readInt16BE(2);
            const correlationId = request.readInt32BE(4);

            if (apiKey === API_VERSIONS && apiVersion > 2) socket.write(unsupportedApiVersionsResponse(correlationId));
            if (apiKey === API_VERSIONS && apiVersion <= 2) socket.write(apiVersionsResponse(correlationId));
            if (apiKey === METADATA) socket.write(metadataResponse(correlationId, this.port));
        }
    }
}

describe('Cluster recovery', () => {
    let broker: FakeBroker | undefined;

    const createCluster = (port: number) =>
        new Cluster({
            clientId: 'kafka-ts-test',
            bootstrapServers: [{ host: '127.0.0.1', port }],
            sasl: null,
            ssl: null,
            requestTimeout: 2_000,
            connectTimeout: 1_000,
        });

    const stopBroker = async () => {
        await broker!.stop();
        await new Promise((resolve) => setTimeout(resolve, 100));
    };

    afterEach(async () => {
        await broker?.stop();
        broker = undefined;
    });

    it('reconnects after the brokers go away and come back', async () => {
        broker = new FakeBroker();
        await broker.start();
        const { port } = broker;

        const cluster = createCluster(port);
        await cluster.connect();
        await expect(cluster.ensureConnected()).resolves.toBeUndefined();

        await stopBroker();
        await expect(cluster.ensureConnected()).rejects.toThrow(/No seed brokers found/);

        broker = new FakeBroker();
        await broker.start(port);

        await expect(cluster.ensureConnected()).resolves.toBeUndefined();
        await cluster.disconnect();
    });

    it('reconnects after a disconnect the peer never acknowledges', async () => {
        broker = new FakeBroker();
        await broker.start();

        const cluster = createCluster(broker.port);
        await cluster.connect();

        await cluster.disconnect();

        await cluster.ensureConnected();
        await expect(cluster.sendRequest(API.METADATA, { topics: [] })).resolves.toBeTruthy();

        await cluster.disconnect();
    });

    it('recovers repeatedly across several outages', async () => {
        broker = new FakeBroker();
        await broker.start();
        const { port } = broker;

        const cluster = createCluster(port);
        await cluster.connect();

        for (let i = 0; i < 3; i++) {
            await stopBroker();
            await expect(cluster.ensureConnected()).rejects.toThrow();

            broker = new FakeBroker();
            await broker.start(port);
            await expect(cluster.ensureConnected()).resolves.toBeUndefined();
        }

        await cluster.disconnect();
    });

    it('reconnects the seed broker after a request times out on an unresponsive connection', async () => {
        broker = new FakeBroker();
        await broker.start();

        const cluster = createCluster(broker.port);
        await cluster.connect();

        broker.stopRespondingOnOpenSockets();
        await expect(cluster.sendRequest(API.METADATA, { topics: [] })).rejects.toThrow(/timed out/);

        await cluster.ensureConnected();
        await expect(cluster.sendRequest(API.METADATA, { topics: [] })).resolves.toBeTruthy();

        await cluster.disconnect();
    });

    it('keeps the seed connection when switching to the same broker', async () => {
        broker = new FakeBroker();
        await broker.start();

        const cluster = createCluster(broker.port);
        await cluster.connect();
        await cluster.setSeedBroker(1);
        await cluster.setSeedBroker(1);

        expect(broker.openSockets.size).toBe(1);
        await cluster.disconnect();
    });

    it('does not keep a broker connection acquired while disconnecting', async () => {
        broker = new FakeBroker();
        await broker.start();

        const cluster = createCluster(broker.port);
        await cluster.connect();

        const request = cluster.sendRequestToNode(1)(API.METADATA, { topics: [] });
        await cluster.disconnect();

        await expect(request).rejects.toThrow(/Cluster is not connected/);
        await new Promise((resolve) => setTimeout(resolve, 100));
        expect(broker.openSockets.size).toBe(0);
    });
});
