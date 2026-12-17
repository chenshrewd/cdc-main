import { create } from 'zustand';
import { SyncRequest, SyncRule } from '../api/cdc';

interface CdcState {
    form: SyncRequest;
    updateField: (field: keyof SyncRequest, value: any) => void;
    addRule: (rule?: Partial<SyncRule>) => void;
    removeRule: (index: number) => void;
    updateRule: (index: number, rule: Partial<SyncRule>) => void;
}

export const useCdcStore = create<CdcState>((set) => ({
    form: {
        dbAHostname: 'mysql-source', dbAPort: 3306, dbAUsername: 'root', dbAPassword: '123456', dbADatabase: 'source_db',
        dbBHostname: 'mysql-sink', dbBPort: 3306, dbBUsername: 'root', dbBPassword: '123456', dbBDatabase: 'sink_db',
        pipelineName: 'cdc-sync', parallelism: 1,
        syncRules: [{ direction: 'both', sourceTablePattern: 'users', sinkTablePattern: '' }]
    },
    updateField: (field, value) => set((state) => ({ form: { ...state.form, [field]: value } })),
    addRule: (rule) => set((state) => ({
        form: { ...state.form, syncRules: [...state.form.syncRules, { direction: 'both', sourceTablePattern: '', sinkTablePattern: '', ...rule }] }
    })),
    removeRule: (index) => set((state) => ({
        form: { ...state.form, syncRules: state.form.syncRules.filter((_, i) => i !== index) }
    })),
    updateRule: (index, rule) => set((state) => {
        const newRules = [...state.form.syncRules];
        newRules[index] = { ...newRules[index], ...rule };
        return { form: { ...state.form, syncRules: newRules } };
    }),
}));