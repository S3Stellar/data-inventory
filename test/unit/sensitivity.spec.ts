import { classify, ScanFinding } from '../../src/classification/sensitivity';

const f = (type: string, confidence: 'high' | 'medium' = 'high', masked = '****'): ScanFinding => ({
  type,
  confidence,
  masked,
  line: 1,
  col: 1,
});

describe('classify', () => {
  it('returns none for clean content', () => {
    expect(classify([])).toEqual({ sensitivity: 'none', findingsByType: {}, sampleFindings: [] });
  });

  it('marks payment and bank data as high', () => {
    expect(classify([f('email'), f('credit_card')]).sensitivity).toBe('high');
    expect(classify([f('iban')]).sensitivity).toBe('high');
  });

  it('downgrades a medium-confidence finding by one level', () => {
    expect(classify([f('us_ssn', 'medium')]).sensitivity).toBe('medium');
    expect(classify([f('israeli_id', 'medium')]).sensitivity).toBe('low');
    expect(classify([f('israeli_id', 'high')]).sensitivity).toBe('medium');
  });

  it('treats many contact fields as a contact list (medium)', () => {
    const emails = Array.from({ length: 10 }, () => f('email'));
    expect(classify(emails.slice(0, 9)).sensitivity).toBe('low');
    expect(classify(emails).sensitivity).toBe('medium');
  });

  it('counts by type and keeps the most sensitive masked samples first', () => {
    const c = classify([f('email', 'high', 'a***@x.io'), f('email'), f('credit_card', 'high', '**** 1111')], 2);
    expect(c.findingsByType).toEqual({ email: 2, credit_card: 1 });
    expect(c.sampleFindings).toHaveLength(2);
    expect(c.sampleFindings[0]).toEqual({ type: 'credit_card', masked: '**** 1111', line: 1, confidence: 'high' });
  });

  it('never stores fields beyond the masked sample shape', () => {
    const c = classify([{ ...f('iban'), col: 9 }]);
    expect(Object.keys(c.sampleFindings[0]).sort()).toEqual(['confidence', 'line', 'masked', 'type']);
  });
});
