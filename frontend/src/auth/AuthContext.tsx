import React, { createContext, useContext, useEffect, useState } from 'react';
import {
  api,
  refreshAccessToken,
  registerAuthCallbacks,
  setAccessToken,
  type AuthUser,
} from '../api/client';
import { wsClient } from '../api/wsClient';

interface AuthContextValue {
  user: AuthUser | null;
  loading: boolean;
  isAdmin: boolean;
  login: (username: string, password: string) => Promise<void>;
  logout: () => Promise<void>;
}

const AuthContext = createContext<AuthContextValue | null>(null);

export const AuthProvider: React.FC<{ children: React.ReactNode }> = ({ children }) => {
  const [user, setUser] = useState<AuthUser | null>(null);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    registerAuthCallbacks((token, updatedUser) => {
      if (!token) {
        wsClient.stop();
        setUser(null);
      } else if (updatedUser) {
        setUser(updatedUser);
      }
    });

    // Restore session using HttpOnly refresh cookie if present
    void refreshAccessToken()
      .then((token) => {
        if (token) {
          wsClient.start();
        }
      })
      .finally(() => {
        setLoading(false);
      });

    return () => {
      wsClient.stop();
    };
  }, []);

  const login = async (username: string, password: string) => {
    const res = await api.login(username, password);
    setAccessToken(res.accessToken);
    setUser(res.user);
    wsClient.start();
  };

  const logout = async () => {
    try {
      await api.logout();
    } catch {
      // ignore
    }
    wsClient.stop();
    setAccessToken(null);
    setUser(null);
  };

  return (
    <AuthContext.Provider
      value={{
        user,
        loading,
        isAdmin: user?.role === 'admin',
        login,
        logout,
      }}
    >
      {children}
    </AuthContext.Provider>
  );
};

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) throw new Error('useAuth must be used inside AuthProvider');
  return ctx;
}
