#!/usr/bin/env python3
"""
WordCrunch Master - Serveur de distribution de combinaisons pour attaques distribuées
"""

import argparse
import socket
import threading
import queue
import time
import itertools
import json
import sys
import os
from dataclasses import dataclass
from typing import List, Dict, Tuple
from enum import Enum

class ClientStatus(Enum):
    IDLE = "idle"
    WORKING = "working"
    FINISHED = "finished"
    ERROR = "error"

@dataclass
class Client:
    """Représente un client connecté"""
    conn: socket.socket
    addr: tuple
    status: ClientStatus
    assigned_range: Tuple[int, int] = None
    progress: float = 0.0
    start_time: float = None
    client_id: str = None

class WorkChunker:
    """Découpe le travail en chunks pour distribution"""
    
    @staticmethod
    def calculate_total_combinations(words_count: int, min_words: int, max_words: int) -> int:
        """Calcule le nombre total de combinaisons"""
        total = 0
        for r in range(min_words, max_words + 1):
            total += words_count ** r
        return total
    
    @staticmethod
    def generate_chunks(total: int, num_chunks: int) -> List[Tuple[int, int]]:
        """Divise le travail en chunks"""
        chunk_size = total // num_chunks
        chunks = []
        
        for i in range(num_chunks):
            start = i * chunk_size
            end = start + chunk_size if i < num_chunks - 1 else total
            chunks.append((start, end))
        
        return chunks
    
    @staticmethod
    def index_to_combination(words: List[str], index: int, min_words: int, max_words: int) -> str:
        """Convertit un index en combinaison spécifique"""
        # Cette fonction permet de générer la combinaison correspondant à un index
        # sans avoir à générer toutes les combinaisons précédentes
        remaining = index
        current_length = min_words
        
        while current_length <= max_words:
            combos_at_length = len(words) ** current_length
            
            if remaining < combos_at_length:
                # La combinaison est à cette longueur
                result = []
                idx = remaining
                
                for i in range(current_length):
                    idx, char_idx = divmod(idx, len(words))
                    result.append(words[char_idx])
                
                # Inverser car on a pris de droite à gauche
                return ''.join(reversed(result))
            else:
                remaining -= combos_at_length
                current_length += 1
        
        raise ValueError("Index hors limites")

class WordCrunchMaster:
    """Serveur maître qui coordonne les clients"""
    
    def __init__(self, args):
        self.args = args
        self.clients: Dict[str, Client] = {}
        self.chunks = []
        self.assigned_chunks = set()
        self.lock = threading.Lock()
        self.running = True
        self.words = []
        self.total_combinations = 0
        self.completed_chunks = 0
        
    def load_words(self):
        """Charge la liste de mots"""
        try:
            with open(self.args.wordlist, 'r', encoding='utf-8', errors='ignore') as f:
                self.words = [line.strip() for line in f if line.strip()]
                
            if not self.words:
                print("[-] Erreur: Aucun mot trouvé dans le fichier")
                sys.exit(1)
                
            self.total_combinations = WorkChunker.calculate_total_combinations(
                len(self.words), self.args.min, self.args.max
            )
            
            print(f"[+] {len(self.words)} mots chargés")
            print(f"[+] Total combinaisons: {self.total_combinations:,}")
            
        except FileNotFoundError:
            print(f"[-] Erreur: Fichier {self.args.wordlist} introuvable")
            sys.exit(1)
    
    def generate_chunks(self):
        """Génère les chunks de travail"""
        num_chunks = max(self.args.chunks, len(self.words) * (self.args.max - self.args.min + 1))
        self.chunks = WorkChunker.generate_chunks(self.total_combinations, num_chunks)
        print(f"[+] Travail divisé en {len(self.chunks)} chunks")
    
    def handle_client(self, client: Client):
        """Gère la communication avec un client"""
        try:
            # Envoyer les paramètres de configuration
            config = {
                'words': self.words,
                'min_words': self.args.min,
                'max_words': self.args.max,
                'separator': self.args.separator,
                'total_combinations': self.total_combinations
            }
            
            client.conn.send(json.dumps(config).encode('utf-8'))
            
            while self.running:
                # Recevoir la requête du client
                try:
                    data = client.conn.recv(1024).decode('utf-8')
                    if not data:
                        break
                        
                    request = json.loads(data)
                    
                    if request['action'] == 'get_work':
                        with self.lock:
                            # Assigner un chunk disponible
                            chunk = self.get_next_chunk()
                            
                            if chunk:
                                response = {
                                    'status': 'work',
                                    'chunk_start': chunk[0],
                                    'chunk_end': chunk[1],
                                    'chunk_id': len(self.assigned_chunks) - 1
                                }
                                client.assigned_range = chunk
                                client.status = ClientStatus.WORKING
                                client.start_time = time.time()
                                print(f"[+] Chunk {chunk[0]}-{chunk[1]} assigné à {client.addr[0]}")
                            else:
                                response = {'status': 'no_work'}
                                client.status = ClientStatus.IDLE
                                
                        client.conn.send(json.dumps(response).encode('utf-8'))
                        
                    elif request['action'] == 'update_progress':
                        with self.lock:
                            client.progress = request['progress']
                            print(f"[*] {client.addr[0]}: {request['progress']:.1f}%")
                            
                    elif request['action'] == 'work_complete':
                        with self.lock:
                            self.completed_chunks += 1
                            client.status = ClientStatus.FINISHED
                            client.progress = 100.0
                            
                            # Vérifier si le mot de passe a été trouvé
                            if request.get('found'):
                                print(f"[+] MOT DE PASSE TROUVÉ par {client.addr[0]}!")
                                print(f"[+] Mot de passe: {request['password']}")
                                self.broadcast_stop(request['password'])
                                return
                                
                            print(f"[+] Chunk complété par {client.addr[0]}")
                            print(f"[+] Progression globale: {self.completed_chunks}/{len(self.chunks)} chunks")
                            
                    elif request['action'] == 'heartbeat':
                        client.conn.send(json.dumps({'status': 'alive'}).encode('utf-8'))
                        
                except (json.JSONDecodeError, KeyError) as e:
                    print(f"[-] Erreur de communication avec {client.addr[0]}: {e}")
                    break
                    
        except ConnectionError:
            print(f"[-] Client {client.addr[0]} déconnecté")
        finally:
            with self.lock:
                # Libérer le chunk si le client avait du travail
                if client.assigned_range and client.assigned_range in self.assigned_chunks:
                    self.assigned_chunks.remove(client.assigned_range)
                    print(f"[+] Chunk libéré par {client.addr[0]}")
            
            client.conn.close()
            if client.client_id in self.clients:
                del self.clients[client.client_id]
    
    def get_next_chunk(self):
        """Retourne le prochain chunk disponible"""
        for chunk in self.chunks:
            if chunk not in self.assigned_chunks:
                self.assigned_chunks.add(chunk)
                return chunk
        return None
    
    def broadcast_stop(self, password: str):
        """Informe tous les clients d'arrêter (mot de passe trouvé)"""
        stop_msg = json.dumps({
            'action': 'stop',
            'password': password
        }).encode('utf-8')
        
        for client in list(self.clients.values()):
            try:
                client.conn.send(stop_msg)
            except:
                pass
        
        self.running = False
        print("[+] Tous les clients ont été notifiés")
    
    def accept_clients(self, server_socket):
        """Accepte les nouvelles connexions clientes"""
        print(f"[+] Serveur en écoute sur {self.args.host}:{self.args.port}")
        
        while self.running:
            try:
                conn, addr = server_socket.accept()
                client_id = f"{addr[0]}:{addr[1]}"
                
                client = Client(
                    conn=conn,
                    addr=addr,
                    status=ClientStatus.IDLE,
                    client_id=client_id
                )
                
                with self.lock:
                    self.clients[client_id] = client
                
                print(f"[+] Nouveau client connecté: {addr[0]}:{addr[1]}")
                
                # Démarrer un thread pour gérer ce client
                thread = threading.Thread(target=self.handle_client, args=(client,))
                thread.daemon = True
                thread.start()
                
            except OSError:
                break
    
    def monitor_clients(self):
        """Affiche le statut des clients périodiquement"""
        while self.running:
            time.sleep(10)
            with self.lock:
                active = sum(1 for c in self.clients.values() if c.status != ClientStatus.ERROR)
                working = sum(1 for c in self.clients.values() if c.status == ClientStatus.WORKING)
                print(f"[*] Statut: {active} clients actifs, {working} en cours, {self.completed_chunks}/{len(self.chunks)} chunks complétés")
    
    def run(self):
        """Exécute le serveur maître"""
        self.load_words()
        self.generate_chunks()
        
        # Créer le socket serveur
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        
        try:
            server_socket.bind((self.args.host, self.args.port))
            server_socket.listen(10)
            
            # Thread pour accepter les clients
            accept_thread = threading.Thread(target=self.accept_clients, args=(server_socket,))
            accept_thread.daemon = True
            accept_thread.start()
            
            # Thread pour le monitoring
            monitor_thread = threading.Thread(target=self.monitor_clients)
            monitor_thread.daemon = True
            monitor_thread.start()
            
            print("[+] Serveur maître démarré. Appuyez sur Ctrl+C pour arrêter.")
            print("[+] En attente de clients...")
            
            # Boucle principale
            while self.running:
                time.sleep(1)
                
                # Vérifier si tout est terminé
                with self.lock:
                    if self.completed_chunks >= len(self.chunks):
                        print("[+] Tous les chunks ont été traités")
                        print("[-] Mot de passe non trouvé")
                        self.running = False
                
        except KeyboardInterrupt:
            print("\n[+] Arrêt demandé...")
        except Exception as e:
            print(f"[-] Erreur: {e}")
        finally:
            self.running = False
            server_socket.close()
            print("[+] Serveur arrêté")

def main():
    parser = argparse.ArgumentParser(description='WordCrunch Master - Serveur de distribution')
    
    # Paramètres réseau
    parser.add_argument('--host', default='0.0.0.0',
                       help='Adresse IP à écouter (défaut: 0.0.0.0)')
    parser.add_argument('--port', type=int, default=9999,
                       help='Port d\'écoute (défaut: 9999)')
    parser.add_argument('--chunks', type=int, default=100,
                       help='Nombre de chunks (défaut: 100)')
    
    # Paramètres WordCrunch
    parser.add_argument('-w', '--wordlist', required=True,
                       help='Fichier de mots (un par ligne)')
    parser.add_argument('-m', '--min', type=int, default=1,
                       help='Nombre minimum de mots par combinaison')
    parser.add_argument('-M', '--max', type=int, default=2,
                       help='Nombre maximum de mots par combinaison')
    parser.add_argument('-s', '--separator', default='',
                       help='Séparateur entre les mots')
    
    args = parser.parse_args()
    
    master = WordCrunchMaster(args)
    master.run()

if __name__ == '__main__':
    main()
