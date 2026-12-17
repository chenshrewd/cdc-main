import React, { useState } from 'react';
import { Card, Form, Input, InputNumber, Select, Button, Table, Space, Tag, Typography, Alert, Divider, message, Row, Col } from 'antd';
import { PlusOutlined, DeleteOutlined, PlayCircleOutlined, CheckCircleOutlined, StopOutlined, ReloadOutlined, FileTextOutlined } from '@ant-design/icons';
import { useRequest } from 'ahooks';
import axios from 'axios';

const { Title, Text } = Typography;
const request = axios.create({ baseURL: '/api/cdc' });

const App: React.FC = () => {
    // 1:1 数据模型复刻
    const [formData, setFormData] = useState({
        dbAHostname: 'mysql-source', dbAPort: 3306, dbAUsername: 'root', dbAPassword: '123456', dbADatabase: 'source_db',
        dbBHostname: 'mysql-sink', dbBPort: 3306, dbBUsername: 'root', dbBPassword: '123456', dbBDatabase: 'sink_db',
        pipelineName: 'cdc-sync', parallelism: 1,
        syncRules: [{ direction: 'both', sourceTablePattern: 'users', sinkTablePattern: '' }]
    });

    const [yamlContent, setYamlContent] = useState<string>('');

    // 状态轮询
    const { data: statusData, loading: statusLoading, refresh: refreshStatus } = useRequest(
        () => request.get('/status'),
        { pollingInterval: 5000 }
    );

    // 1:1 复刻原 addRule / addRegexExample 逻辑
    const addRule = (direction: any = 'both', source = '', sink = '') => {
        setFormData({
            ...formData,
            syncRules: [...formData.syncRules, { direction, sourceTablePattern: source, sinkTablePattern: sink }]
        });
    };

    const updateRule = (index: number, val: any) => {
        const newRules = [...formData.syncRules];
        newRules[index] = { ...newRules[index], ...val };
        setFormData({ ...formData, syncRules: newRules });
    };

    const removeRule = (index: number) => {
        if (formData.syncRules.length > 1) {
            setFormData({ ...formData, syncRules: formData.syncRules.filter((_, i) => i !== index) });
        }
    };

    return (
        <div style={{ maxWidth: 1100, margin: '0 auto', padding: 20, fontFamily: 'sans-serif' }}>
            <header style={{ textAlign: 'center', marginBottom: 20 }}>
                <Title level={3} style={{ color: '#1a73e8', marginBottom: 4 }}>Flink CDC 同步管理</Title>
                <Text type="secondary" style={{ fontSize: 13 }}>配置即代码 — 支持正则匹配的灵活表同步规则</Text>
            </header>

            {/* 原 info-box */}
            <Alert
                message={<Text strong style={{ color: '#1a73e8' }}>防环回机制：</Text>}
                description={
                    <div style={{ fontSize: 13, color: '#1a56a0' }}>
                        CDC 写入时标记 <code>_cdc_origin='cdc_sync'</code>，Flink 自动过滤该标记的事件。
                        每张同步表需包含 <code>_cdc_origin VARCHAR(20)</code> 列 + BEFORE INSERT/UPDATE 触发器。
                    </div>
                }
                type="info"
                style={{ marginBottom: 16, backgroundColor: '#e8f0fe', border: '1px solid #c2d7f2' }}
            />

            {/* Step 1: 数据库连接配置 (1:1 视觉复刻) */}
            <Card title={<span><Tag color="#1a73e8" style={{ borderRadius: '50%', width: 24, height: 24, textAlign: 'center', lineHeight: '22px', padding: 0 }}>1</Tag> 数据库连接配置</span>} style={{ marginBottom: 16 }}>
                <Row gutter={16} align="middle">
                    <Col span={11}>
                        <div style={{ background: '#e8f0fe', border: '1px solid #c2d7f2', padding: 12, borderRadius: 6 }}>
                            <Title level={5} style={{ color: '#1a73e8', marginTop: 0 }}>数据库 A</Title>
                            <Space direction="vertical" style={{ width: '100%' }}>
                                <Row gutter={8}>
                                    <Col span={18}><Text style={{ fontSize: 12 }}>主机名</Text><Input value={formData.dbAHostname} onChange={e => setFormData({...formData, dbAHostname: e.target.value})} /></Col>
                                    <Col span={6}><Text style={{ fontSize: 12 }}>端口</Text><InputNumber value={formData.dbAPort} onChange={v => setFormData({...formData, dbAPort: v || 3306})} style={{ width: '100%' }} /></Col>
                                </Row>
                                <Row gutter={8}>
                                    <Col span={12}><Text style={{ fontSize: 12 }}>用户名</Text><Input value={formData.dbAUsername} onChange={e => setFormData({...formData, dbAUsername: e.target.value})} /></Col>
                                    <Col span={12}><Text style={{ fontSize: 12 }}>密码</Text><Input.Password value={formData.dbAPassword} onChange={e => setFormData({...formData, dbAPassword: e.target.value})} /></Col>
                                </Row>
                                <Text style={{ fontSize: 12 }}>数据库名</Text>
                                <Input value={formData.dbADatabase} onChange={e => setFormData({...formData, dbADatabase: e.target.value})} />
                            </Space>
                        </div>
                    </Col>
                    <Col span={2} style={{ textAlign: 'center', fontSize: 24, color: '#5f6368' }}>⇄</Col>
                    <Col span={11}>
                        <div style={{ background: '#e6f4ea', border: '1px solid #c8e6c9', padding: 12, borderRadius: 6 }}>
                            <Title level={5} style={{ color: '#34a853', marginTop: 0 }}>数据库 B</Title>
                            <Space direction="vertical" style={{ width: '100%' }}>
                                <Row gutter={8}>
                                    <Col span={18}><Text style={{ fontSize: 12 }}>主机名</Text><Input value={formData.dbBHostname} onChange={e => setFormData({...formData, dbBHostname: e.target.value})} /></Col>
                                    <Col span={6}><Text style={{ fontSize: 12 }}>端口</Text><InputNumber value={formData.dbBPort} onChange={v => setFormData({...formData, dbBPort: v || 3306})} style={{ width: '100%' }} /></Col>
                                </Row>
                                <Row gutter={8}>
                                    <Col span={12}><Text style={{ fontSize: 12 }}>用户名</Text><Input value={formData.dbBUsername} onChange={e => setFormData({...formData, dbBUsername: e.target.value})} /></Col>
                                    <Col span={12}><Text style={{ fontSize: 12 }}>密码</Text><Input.Password value={formData.dbBPassword} onChange={e => setFormData({...formData, dbBPassword: e.target.value})} /></Col>
                                </Row>
                                <Text style={{ fontSize: 12 }}>数据库名</Text>
                                <Input value={formData.dbBDatabase} onChange={e => setFormData({...formData, dbBDatabase: e.target.value})} />
                            </Space>
                        </div>
                    </Col>
                </Row>
                <Row gutter={16} style={{ marginTop: 12 }}>
                    <Col span={12}>
                        <Text style={{ fontSize: 12, display: 'block', marginBottom: 4 }}>Pipeline 名称</Text>
                        <Input
                            value={formData.pipelineName}
                            onChange={e => setFormData({...formData, pipelineName: e.target.value})}
                        />
                    </Col>
                    <Col span={4}>
                        <Text style={{ fontSize: 12, display: 'block', marginBottom: 4 }}>并行度</Text>
                        <InputNumber
                            min={1}
                            style={{ width: '100%' }}
                            value={formData.parallelism}
                            onChange={v => setFormData({...formData, parallelism: v || 1})}
                        />
                    </Col>
                </Row>
            </Card>

            {/* Step 2: 同步规则配置 (1:1 逻辑复刻) */}
            <Card title={<span><Tag color="#1a73e8" style={{ borderRadius: '50%', width: 24, height: 24, textAlign: 'center', lineHeight: '22px', padding: 0 }}>2</Tag> 同步规则配置</span>} style={{ marginBottom: 16 }}>
                <Text style={{ fontSize: 13, color: '#666', display: 'block', marginBottom: 12 }}>
                    定义从源表到目标表的同步任务。表名支持正则表达式。
                </Text>
                <Table
                    dataSource={formData.syncRules}
                    pagination={false}
                    size="small"
                    rowKey={(_, i) => i!}
                    columns={[
                        {
                            title: '同步方向',
                            width: 150,
                            render: (_, __, i) => (
                                <Select value={formData.syncRules[i].direction} onChange={v => updateRule(i, { direction: v })} style={{ width: '100%' }}>
                                    <Select.Option value="both">双向 (A⇄B)</Select.Option>
                                    <Select.Option value="AtoB">A→B</Select.Option>
                                    <Select.Option value="BtoA">B→A</Select.Option>
                                </Select>
                            )
                        },
                        {
                            title: '源表模式',
                            render: (_, __, i) => <Input className="pattern-input" value={formData.syncRules[i].sourceTablePattern} placeholder="表名或正则" onChange={e => updateRule(i, { sourceTablePattern: e.target.value })} />
                        },
                        {
                            title: <span>目标表模式 <small style={{ fontWeight: 'normal', color: '#999' }}>(不填则同名)</small></span>,
                            render: (_, __, i) => <Input className="pattern-input" value={formData.syncRules[i].sinkTablePattern || ''} placeholder="留空则使用源表名" onChange={e => updateRule(i, { sinkTablePattern: e.target.value })} />
                        },
                        {
                            title: '',
                            width: 60,
                            render: (_, __, i) => <Button type="primary" danger size="small" icon={<DeleteOutlined />} onClick={() => removeRule(i)} />
                        }
                    ]}
                />
                <Space style={{ marginTop: 12 }}>
                    <Button icon={<PlusOutlined />} onClick={() => addRule()}>添加同步规则</Button>
                    <Button icon={<PlusOutlined />} onClick={() => addRule('AtoB', 'log_.*')}>添加正则示例</Button>
                </Space>
            </Card>

            {/* Step 3: 操作 (1:1 接口复刻) */}
            <Card title={<span><Tag color="#1a73e8" style={{ borderRadius: '50%', width: 24, height: 24, textAlign: 'center', lineHeight: '22px', padding: 0 }}>3</Tag> 操作</span>} style={{ marginBottom: 16 }}>
                <Space size="middle">
                    <Button icon={<FileTextOutlined />} onClick={async () => {
                        const res = await request.post('/generate-yaml', formData);
                        setYamlContent(res.data.yaml);
                        message.success('Pipeline YAML 已生成');
                    }}>预览 Pipeline YAML</Button>

                    <Button type="primary" style={{ backgroundColor: '#34a853' }} icon={<CheckCircleOutlined />} onClick={async () => {
                        const res = await request.post('/submit', formData);
                        if (res.data.yamlContent) setYamlContent(res.data.yamlContent);
                        message.success(res.data.message || '提交成功');
                        setTimeout(refreshStatus, 2000);
                    }}>提交同步任务</Button>

                    <Button danger icon={<StopOutlined />} onClick={async () => {
                        await request.post('/stop');
                        message.warning('正在停止所有任务');
                        setTimeout(refreshStatus, 2000);
                    }}>停止所有任务</Button>

                    <Button icon={<ReloadOutlined />} onClick={refreshStatus} loading={statusLoading}>刷新状态</Button>
                </Space>

                {yamlContent && (
                    <div style={{ marginTop: 20 }}>
                        <Title level={5}>Pipeline YAML 预览</Title>
                        <pre style={{ background: '#1e1e1e', color: '#d4d4d4', padding: 16, borderRadius: 6, fontSize: 13, maxHeight: 400, overflow: 'auto' }}>
              {yamlContent}
            </pre>
                    </div>
                )}
            </Card>

            {/* Flink 任务状态表格 (1:1 复刻) */}
            <Card title="Flink 任务状态">
                <Table
                    dataSource={statusData?.data?.jobs || []}
                    loading={statusLoading}
                    size="small"
                    rowKey="jid"
                    columns={[
                        { title: 'Job ID', dataIndex: 'jid', render: (id) => <code style={{ fontSize: 12 }}>{id.substring(0, 12)}...</code> },
                        { title: '名称', dataIndex: 'name' },
                        {
                            title: '状态',
                            dataIndex: 'state',
                            render: (s) => {
                                const colors: any = { 'RUNNING': 'green', 'CANCELED': 'volcano', 'FINISHED': 'blue', 'CREATED': 'gold' };
                                return <Tag color={colors[s] || 'default'}>{s}</Tag>
                            }
                        },
                        { title: '开始时间', dataIndex: 'start-time', render: (t) => t ? new Date(t).toLocaleString() : '-' },
                        {
                            title: '操作',
                            render: (_, record) => record.state === 'RUNNING' && (
                                <Button type="link" danger size="small" onClick={async () => {
                                    await request.post(`/stop/${record.jid}`);
                                    message.info(`任务 ${record.jid.substring(0,8)} 已停止`);
                                    refreshStatus();
                                }}>停止</Button>
                            )
                        }
                    ]}
                    locale={{ emptyText: '暂无任务' }}
                />
            </Card>
        </div>
    );
};

export default App;