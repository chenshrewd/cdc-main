import axios from 'axios';

const request = axios.create({ baseURL: '/api/cdc' });

export interface SyncRule {
    direction: 'both' | 'AtoB' | 'BtoA';
    sourceTablePattern: string;
    sinkTablePattern: string | null;
}

export interface SyncRequest {
    dbAHostname: string; dbAPort: number; dbAUsername: string; dbAPassword: string; dbADatabase: string;
    dbBHostname: string; dbBPort: number; dbBUsername: string; dbBPassword: string; dbBDatabase: string;
    pipelineName: string; parallelism: number; syncRules: SyncRule[];
}

export const cdcApi = {
    generateYaml: (data: SyncRequest) => request.post('/generate-yaml', data),
    submitJob: (data: SyncRequest) => request.post('/submit', data),
    stopAll: () => request.post('/stop'),
    stopJob: (jid: string) => request.post(`/stop/${jid}`),
    getStatus: () => request.get('/status'),
};