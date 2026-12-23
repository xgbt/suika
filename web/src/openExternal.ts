// 桌面应用的 WebView 不处理新窗口，交给外壳用系统浏览器打开。

type Bridge = { postMessage(message: string): void };

declare global {
  interface Window {
    webkit?: { messageHandlers?: { external?: Bridge } }; // macOS、Linux
    chrome?: { webview?: Bridge }; // Windows
  }
}

export function openExternal(url: string) {
  const bridge = window.webkit?.messageHandlers?.external ?? window.chrome?.webview;
  if (bridge) {
    bridge.postMessage(url);
  } else {
    window.open(url, '_blank', 'noopener,noreferrer');
  }
}
