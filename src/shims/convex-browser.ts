export class ConvexHttpClient {
  constructor(..._args: any[]) {}
  setAdminAuth(..._args: any[]): void {}
  setAuth(..._args: any[]): void {}
  query(..._args: any[]): Promise<any> { return Promise.resolve({}); }
  action(..._args: any[]): Promise<any> { return Promise.resolve({}); }
  mutation(..._args: any[]): Promise<any> { return Promise.resolve({}); }
}

export class ConvexClient extends ConvexHttpClient {
  onUpdate(..._args: any[]): () => void { return () => {}; }
  close(): Promise<void> { return Promise.resolve(); }
}
