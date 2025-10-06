import React, { useEffect, useState, useRef } from 'react';
import dynamic from 'next/dynamic';
import { LineChart, Line, XAxis, YAxis, Tooltip, CartesianGrid, ReferenceLine, ResponsiveContainer } from 'recharts';
import Head from 'next/head';

type RsiMsg = {
  token_address: string;
  rsi: number;
  timestamp: string;
  last_price: number;
};

type PricePoint = {
  time: string;
  price: number;
  rsi: number;
};

const WS_URL = process.env.NEXT_PUBLIC_WS_URL || 'ws://localhost:4000';

export default function Home() {
  const [selectedToken, setSelectedToken] = useState<string | null>(null);
  const [tokens, setTokens] = useState<string[]>([]);
  const [dataMap, setDataMap] = useState<Record<string, PricePoint[]>>({});
  const wsRef = useRef<WebSocket | null>(null);

  useEffect(() => {
    const ws = new WebSocket(WS_URL);
    wsRef.current = ws;
    ws.onopen = () => console.log('Connected to RSI WS');
    ws.onmessage = (event) => {
      try {
        const msg: RsiMsg = JSON.parse(event.data);
        setDataMap(prev => {
          const arr = prev[msg.token_address] ? [...prev[msg.token_address]] : [];
          const point: PricePoint = {
            time: (new Date(msg.timestamp)).toLocaleTimeString(),
            price: msg.last_price,
            rsi: Math.round(msg.rsi * 100) / 100
          };
          arr.push(point);
          if (arr.length > 50) arr.shift();

          const updated = { ...prev, [msg.token_address]: arr };

          // update token list
          setTokens(tks => {
            if (!tks.includes(msg.token_address)) {
              const newT = [...tks, msg.token_address];
              if (!selectedToken) setSelectedToken(msg.token_address);
              return newT;
            }
            return tks;
          });

          return updated;
        });
      } catch (e) {
        console.error('Invalid message', e);
      }
    };

    ws.onclose = () => console.log('WS closed');
    ws.onerror = (e) => console.error('WS error', e);

    return () => {
      ws.close();
    };
  }, []);

  const currentData = selectedToken ? (dataMap[selectedToken] || []) : [];

  const latestPoint = currentData.length ? currentData[currentData.length - 1] : null;

  return (
    <>
      <Head>
        <title>Real-time RSI Dashboard</title>
      </Head>
      <div style={{ padding: 16, fontFamily: 'Inter, Arial, sans-serif' }}>
        <h1>Real-time Trading Analytics (RSI)</h1>

        <div style={{ display: 'flex', gap: 12, alignItems: 'center', marginBottom: 12 }}>
          <label>Token:</label>
          <select value={selectedToken || ''} onChange={e => setSelectedToken(e.target.value || null)}>
            {tokens.map(t => <option key={t} value={t}>{t}</option>)}
          </select>

          <div style={{ marginLeft: 'auto', display: 'flex', gap: 12 }}>
            <div style={{ padding: 8, border: '1px solid #ddd', borderRadius: 6 }}>
              <div style={{ fontSize: 12, color: '#666' }}>Price</div>
              <div style={{ fontSize: 18 }}>{latestPoint ? latestPoint.price : '-'}</div>
            </div>
            <div style={{ padding: 8, border: '1px solid #ddd', borderRadius: 6 }}>
              <div style={{ fontSize: 12, color: '#666' }}>RSI</div>
              <div style={{ fontSize: 18 }}>{latestPoint ? latestPoint.rsi : '-'}</div>
            </div>
          </div>
        </div>

        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 24 }}>
          <div style={{ height: 350, background: '#fff', padding: 12, borderRadius: 8, boxShadow: '0 2px 6px rgba(0,0,0,0.05)' }}>
            <h3>Price</h3>
            <ResponsiveContainer width="100%" height="90%">
              <LineChart data={currentData}>
                <CartesianGrid strokeDasharray="3 3" />
                <XAxis dataKey="time" />
                <YAxis domain={['auto', 'auto']} />
                <Tooltip />
                <Line type="monotone" dataKey="price" stroke="#8884d8" dot={false} />
              </LineChart>
            </ResponsiveContainer>
          </div>

          <div style={{ height: 350, background: '#fff', padding: 12, borderRadius: 8, boxShadow: '0 2px 6px rgba(0,0,0,0.05)' }}>
            <h3>RSI</h3>
            <ResponsiveContainer width="100%" height="90%">
              <LineChart data={currentData}>
                <CartesianGrid strokeDasharray="3 3" />
                <XAxis dataKey="time" />
                <YAxis domain={[0, 100]} />
                <Tooltip />
                <ReferenceLine y={70} stroke="red" strokeDasharray="3 3" />
                <ReferenceLine y={30} stroke="green" strokeDasharray="3 3" />
                <Line type="monotone" dataKey="rsi" stroke="#82ca9d" dot={false} />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>
    </>
  );
}
