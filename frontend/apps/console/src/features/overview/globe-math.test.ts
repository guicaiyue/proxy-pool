import { describe, expect, it } from 'vitest';
import {
  countryCentroid,
  focusRotation,
  geoToVec,
  greatCircleArc,
  isValidLatLon,
  normalizeLongitude,
  parseLatLon,
  projectPoint,
  resolveNodePosition,
  unprojectSphere,
  unitVec,
} from './globe-math';

describe('globe-math', () => {
  it('validates latitude/longitude pairs', () => {
    expect(isValidLatLon([31.23, 121.47])).toBe(true);
    expect(isValidLatLon([-90, 180])).toBe(true);
    expect(isValidLatLon([91, 0])).toBe(false);
    expect(isValidLatLon([0, 181])).toBe(false);
    expect(isValidLatLon([0, 0, 0])).toBe(false);
    expect(isValidLatLon(['31', '121'])).toBe(false);
    expect(isValidLatLon(null)).toBe(false);
  });

  it('projects a focused coordinate to the centre and unprojects it back', () => {
    const coord = [35.68, 139.76] as const;
    const vec = geoToVec(coord);
    const rotation = focusRotation(vec);
    const projected = projectPoint(vec, rotation.yaw, rotation.pitch, 200, 150, 120);
    expect(projected.x).toBeCloseTo(200, 6);
    expect(projected.y).toBeCloseTo(150, 6);
    expect(projected.z).toBeCloseTo(1, 6);

    const back = unprojectSphere(0, 0, 120, rotation.yaw, rotation.pitch);
    expect(back).not.toBeNull();
    expect(back?.[0]).toBeCloseTo(coord[0], 4);
    expect(back?.[1]).toBeCloseTo(coord[1], 4);
  });

  it('returns null when picking outside the sphere and normalizes longitude', () => {
    expect(unprojectSphere(200, 0, 120, 0, 0)).toBeNull();
    expect(unprojectSphere(0, 0, 0, 0, 0)).toBeNull();
    expect(normalizeLongitude(190)).toBe(-170);
    expect(normalizeLongitude(-190)).toBe(170);
  });

  it('interpolates great-circle arcs with endpoints and a lifted midpoint', () => {
    const a = geoToVec([0, 0]);
    const b = geoToVec([0, 90]);
    const start = greatCircleArc(a, b, 0);
    const end = greatCircleArc(a, b, 1);
    expect(start[0]).toBeCloseTo(a[0], 6);
    expect(start[1]).toBeCloseTo(a[1], 6);
    expect(start[2]).toBeCloseTo(a[2], 6);
    expect(end[0]).toBeCloseTo(b[0], 6);
    expect(end[1]).toBeCloseTo(b[1], 6);
    expect(end[2]).toBeCloseTo(b[2], 6);
    const mid = greatCircleArc(a, b, 0.5);
    expect(Math.hypot(mid[0], mid[1], mid[2])).toBeCloseTo(1.14, 6);

    const antipode = unitVec([-a[0], -a[1], -a[2]]);
    const opposite = greatCircleArc(a, antipode, 0.5);
    expect(opposite.every((value) => Number.isFinite(value))).toBe(true);
  });

  it('parses origin input with ASCII/Chinese commas or whitespace', () => {
    expect(parseLatLon('31.23, 121.47')).toEqual([31.23, 121.47]);
    expect(parseLatLon('31.23，121.47')).toEqual([31.23, 121.47]);
    expect(parseLatLon('  -33.86 151.21 ')).toEqual([-33.86, 151.21]);
    expect(parseLatLon('91, 0')).toBeNull();
    expect(parseLatLon('31.23')).toBeNull();
    expect(parseLatLon('')).toBeNull();
  });

  it('has common country centroids and resolves measured/estimated/unlocated positions', () => {
    expect(countryCentroid('US')).not.toBeNull();
    expect(countryCentroid('jp')).not.toBeNull();
    expect(countryCentroid('UK')).not.toBeNull();
    expect(countryCentroid('ZZ')).toBeNull();
    expect(countryCentroid('')).toBeNull();

    const measured = resolveNodePosition({
      country: 'JP',
      profile: { latitude: 35.68, longitude: 139.76 },
    });
    expect(measured).toEqual({ coord: [35.68, 139.76], estimated: false });

    // A bare (0, 0) profile is treated as not measured, falling back to country.
    const zeroProfile = resolveNodePosition({
      country: 'DE',
      profile: { latitude: 0, longitude: 0 },
    });
    expect(zeroProfile?.estimated).toBe(true);
    expect(zeroProfile?.coord).toEqual(countryCentroid('DE'));

    const profileCountry = resolveNodePosition({
      country: '',
      profile: { country: 'SG' },
    });
    expect(profileCountry?.estimated).toBe(true);
    expect(profileCountry?.coord).toEqual(countryCentroid('SG'));

    expect(resolveNodePosition({ country: '', profile: null })).toBeNull();
    expect(resolveNodePosition({ country: 'ZZ', profile: null })).toBeNull();
  });
});
