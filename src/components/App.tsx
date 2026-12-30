import { useEffect } from 'react';
import { Group, Panel, Separator, useDefaultLayout } from 'react-resizable-panels';
import { HexViewer } from './HexViewer/HexViewer';
import { AstTree } from './AstTree/AstTree';
import { QueryInput } from './QueryInput';
import { decodeBase64Url } from '../core/base64url';
import { useStore } from '../store/store';
import { ClickHouseFormat } from '../core/types/formats';
import {
  DEFAULT_NATIVE_PROTOCOL_VERSION,
  isNativeProtocolVersion,
} from '../core/types/native-protocol';
import logo from '../assets/clickhouse-yellow-badge.svg';
import '../styles/app.css';

function App() {
  const setQuery = useStore((s) => s.setQuery);
  const setFormat = useStore((s) => s.setFormat);
  const setNativeProtocolVersion = useStore((s) => s.setNativeProtocolVersion);
  const verticalLayout = useDefaultLayout({ id: 'vertical-panels' });
  const mainLayout = useDefaultLayout({ id: 'main-panels' });

  useEffect(() => {
    const params = new URLSearchParams(window.location.search);
    const q = params.get('q');
    const f = params.get('f');
    const pv = params.get('pv');

    if (q) {
      try {
        setQuery(decodeBase64Url(q));
      } catch {
        // ignore malformed base64
      }
    }
    if (f && Object.values(ClickHouseFormat).includes(f as ClickHouseFormat)) {
      setFormat(f as ClickHouseFormat);
    }
    if (pv) {
      const parsed = Number(pv);
      if (Number.isInteger(parsed) && isNativeProtocolVersion(parsed)) {
        setNativeProtocolVersion(parsed);
      } else {
        setNativeProtocolVersion(DEFAULT_NATIVE_PROTOCOL_VERSION);
      }
    }

    if (q || f || pv) {
      window.history.replaceState({}, '', window.location.pathname);
    }
  }, []); // eslint-disable-line react-hooks/exhaustive-deps

  return (
    <div className="app">
      <header className="app-header">
        <img src={logo} alt="ClickHouse" className="app-logo" />
        <h1 className="app-title">ClickHouse Format Explorer</h1>
      </header>

      <Group
        orientation="vertical"
        className="app-body"
        defaultLayout={verticalLayout.defaultLayout}
        onLayoutChanged={verticalLayout.onLayoutChanged}
      >
        <Panel id="query" defaultSize="20%" minSize="10%" maxSize="50%">
          <div className="app-query">
            <QueryInput />
          </div>
        </Panel>
        <Separator className="resize-handle-horizontal" />
        <Panel id="main" defaultSize="80%" minSize="30%">
          <main className="app-main">
            <Group
              orientation="horizontal"
              defaultLayout={mainLayout.defaultLayout}
              onLayoutChanged={mainLayout.onLayoutChanged}
            >
              <Panel id="hex" defaultSize="50%" minSize="20%">
                <div className="panel-container">
                  <div className="panel-header">Hex View</div>
                  <div className="panel-content">
                    <HexViewer />
                  </div>
                </div>
              </Panel>
              <Separator className="resize-handle" />
              <Panel id="ast" defaultSize="50%" minSize="20%">
                <div className="panel-container">
                  <div className="panel-header">AST Tree</div>
                  <div className="panel-content">
                    <AstTree />
                  </div>
                </div>
              </Panel>
            </Group>
          </main>
        </Panel>
      </Group>
    </div>
  );
}

export default App;
