export const MAILER = Symbol('MAILER');

export interface Mailer {
  send: (to: string) => Promise<string>;
}
