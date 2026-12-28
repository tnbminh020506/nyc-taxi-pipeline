import React, { useEffect, useRef, useState } from 'react';
import { sendCommand } from '../api';
import { Status } from './DataTable';
import { timestamp } from '../format';

export default function Clock({ simulation, reload, disabled }) {
  const dialog = useRef(null);
  const busy = useRef(false);
  const [message, setMessage] = useState('');
  const [pending, setPending] = useState(false);
  const [speed, setSpeed] = useState('20');
  useEffect(() => {
    if (simulation?.speed != null) setSpeed(String(simulation.speed));
  }, [simulation?.speed]);

  async function command(action, value) {
    if (busy.current) return;
    busy.current = true;
    setMessage('');
    setPending(true);
    try {
      const next = await sendCommand(action, value);
      setMessage(next?.status ? `Command accepted · ${next.status}` : 'Command accepted.');
      reload();
    } catch (error) {
      setMessage(error.message);
    } finally {
      busy.current = false;
      setPending(false);
    }
  }

  return <>
    <button className="primary" disabled={!simulation || disabled} onClick={() => {
      setMessage('');
      dialog.current.showModal();
    }}>Clock controls</button>
    <dialog ref={dialog} aria-labelledby="clock-title">
      <div className="panel-header"><div><h2 id="clock-title">Simulation clock</h2>
        <p>{timestamp(simulation?.now ?? simulation?.simulation_at)}</p></div>
        <form method="dialog"><button>Close</button></form></div>
      <Status value={simulation?.status} />
      <div className="actions clock-actions">
        {['start', 'pause', 'resume', 'stop'].map(action => <button key={action} disabled={pending || !simulation || disabled}
          onClick={() => command(action)}>{action}</button>)}
      </div>
      <form className="actions" onSubmit={event => { event.preventDefault(); command('speed', Number(speed)); }}>
        <label>Replay speed <input type="number" min="0.01" step="any" required value={speed}
          onChange={event => setSpeed(event.target.value)} /></label>
        <button disabled={pending || !simulation || disabled}>Set speed</button>
      </form>
      <p role="status">{message}</p>
    </dialog>
  </>;
}
